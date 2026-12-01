/*
 * This file is part of the ElastiSim software.
 *
 * Copyright (c) 2022, Technical University of Darmstadt, Germany
 *
 * This software may be modified and distributed under the terms of the 3-Clause
 * BSD License. See the LICENSE file in the base directory for details.
 *
 * =============================================================================
 * PATCHED VERSION - src/elastisim_ext/SimulationEngine.cpp
 * =============================================================================
 *
 * Original file: external/elastisim/src/system/SimulationEngine.cpp
 *
 * PROBLEM:
 *   On macOS with newer Xcode SDKs (15.1+), the std::ofstream constructor
 *   becomes ambiguous when passed a nlohmann::json value. This is because
 *   nlohmann::json can implicitly convert to both std::string AND
 *   std::filesystem::path, and std::ofstream has constructors for both types.
 *
 *   Error message:
 *     error: call to constructor of 'std::ofstream' is ambiguous
 *       std::ofstream jobStatistics(Configuration::get("job_statistics"));
 *
 * ROOT CAUSE:
 *   Configuration::get() returns a nlohmann::json object which has implicit
 *   conversion operators to many types including std::string and
 *   std::filesystem::path. The C++17 filesystem library's path constructor
 *   creates ambiguity with the string constructor.
 *
 * FIX (Line 47):
 *   Explicitly convert the json value to std::string using .get<std::string>()
 *   before passing to std::ofstream constructor.
 *
 *   Original: std::ofstream
 * jobStatistics(Configuration::get("job_statistics")); Fixed:    std::ofstream
 * jobStatistics(Configuration::get("job_statistics").get<std::string>());
 *
 PROBLEM 2:
 *   Upstream finalization stops only the ElastiSim actors. The Lustre actors
 *   (client worker, MGS, MDS, OSS) keep waiting for messages, so the shared
 *   SimGrid engine never terminates after the workload completes.
 *
 * FIX 2 (finalization block, "sent Lustre shutdown signal"):
 *   Send sim::fs::lustre_sim::msg::Shutdown to the ElastiSimClientWorker
 *   mailbox before SCHEDULER_FINALIZE. The worker fails in-flight sessions and
 *   forwards the shutdown to the MGS, which fans it out to the OSSes and MDS.
 *
 * =============================================================================
 */

#include "SimulationEngine.h"

#include <fstream>
#include <memory>
#include <simgrid/s4u.hpp>

#include <indicators.hpp>

#include "Configuration.h"
#include "Node.h"
#include "Phase.h"
#include "PlatformManager.h"
#include "SchedMsg.h"
#include "SimMsg.h"
#include "Utility.h"
#include "Workload.h"
#include "core/simulation/message.hpp"
#include "core/simulation/logging.hpp"
#include "elastisim_ext/json_compat.hpp"
#include "fs/lustre_sim/constants.hpp"
#include "fs/lustre_sim/messages/base.hpp"

XBT_LOG_NEW_DEFAULT_CATEGORY(SimulationEngine,
                             "Messages within the SimulationEngine actor");

SimulationEngine::SimulationEngine() = default;

void SimulationEngine::operator()() {

  // initialization
  s4u_Mailbox *mailboxSimulator = s4u_Mailbox::by_name("SimulationEngine");
  s4u_Mailbox *mailboxScheduler = s4u_Mailbox::by_name("Scheduler");

  // PATCHED: Use explicit JSON->string conversion to fix std::ofstream
  // ambiguity between std::string and std::filesystem::path constructors.
  std::ofstream jobStatistics(
      sim::integration::json_to_string(Configuration::get("job_statistics")));

  const auto &numJobsMsg = mailboxSimulator->get_unique<SimMsg>();
  size_t expectedJobs = numJobsMsg->getNumberOfJobs();
  std::vector<std::unique_ptr<Job>> jobs;
  jobs.reserve(expectedJobs);

  indicators::BlockProgressBar progressBar{
      indicators::option::BarWidth{80},
      indicators::option::ForegroundColor{indicators::Color::green},
      indicators::option::ShowElapsedTime{true},
      indicators::option::ShowRemainingTime{true},
      indicators::option::FontStyles{
          std::vector<indicators::FontStyle>{indicators::FontStyle::bold}},
      indicators::option::MaxProgress{expectedJobs},
      indicators::option::PostfixText{"0/" + std::to_string(expectedJobs) +
                                      " jobs processed"}};

  const bool showProgressBar =
      (!Configuration::exists("show_progress_bar") ||
       (bool)Configuration::get("show_progress_bar")) &&
      !XBT_LOG_ISENABLED(root, xbt_log_priority_info);

  if (showProgressBar) {
    indicators::show_console_cursor(false);
    progressBar.set_progress(0);
  }

  // main loop
  int processedJobs = 0;
  size_t numberOfJobs = expectedJobs;
  while (expectedJobs > 0) {
    const auto &payload = mailboxSimulator->get_unique<SimMsg>();
    if (payload->getType() == SUBMIT_JOB) {
      XBT_INFO("Registered job submission");
      jobs.push_back(payload->getJob());
      mailboxScheduler->put(new SchedMsg(JOB_SUBMIT, jobs.back().get()), 0);
    } else if (payload->getType() == JOB_COMPLETED) {
      XBT_INFO("Registered job completion");
      expectedJobs--;
      if (showProgressBar) {
        progressBar.set_option(indicators::option::PostfixText{
            std::to_string(++processedJobs) + "/" +
            std::to_string(numberOfJobs) + " jobs processed"});
        progressBar.tick();
      }
    } else if (payload->getType() == JOB_KILLED) {
      XBT_INFO("Registered job kill");
      expectedJobs--;
      if (showProgressBar) {
        progressBar.set_option(indicators::option::PostfixText{
            std::to_string(++processedJobs) + "/" +
            std::to_string(numberOfJobs) + " jobs processed"});
        progressBar.tick();
      }
    }
  }

  if (showProgressBar) {
    progressBar.mark_as_completed();
    indicators::show_console_cursor(true);
  }

  // finalization
  XBT_INFO("Send finalization");
  {
    // Route the Lustre teardown through the integration worker actor. The
    // worker finalizes any in-flight sessions, then forwards msg::Shutdown to
    // the MGS, which fans out to every OSS and the MDS. This gives a single
    // shutdown origin and also stops the worker's own message loop.
    const std::string worker_mailbox(
        sim::fs::lustre_sim::defaults::CLIENT_WORKER_MAILBOX);
    auto payload = std::make_unique<sim::fs::lustre_sim::msg::Shutdown>();
    auto *shutdown = new sim::core::Message(0, "SimulationEngine",
                                            worker_mailbox, std::move(payload));
    s4u_Mailbox::by_name(worker_mailbox)->put_init(shutdown, 0)->detach();
    SIM_LOG_INFO("SimulationEngine", "sent Lustre shutdown signal to %s",
                 worker_mailbox.c_str());
  }
  mailboxScheduler->put(new SchedMsg(SCHEDULER_FINALIZE), 0);

  jobStatistics << "ID,Type,Submit Time,Start Time,End Time,Wait "
                   "Time,Makespan,Turnaround Time,Status"
                << std::endl;
  for (const auto &job : jobs) {
    jobStatistics << job->getId() << ",";
    switch (job->getType()) {
    case RIGID:
      jobStatistics << "rigid"
                    << ",";
      break;
    case MOLDABLE:
      jobStatistics << "moldable"
                    << ",";
      break;
    case MALLEABLE:
      jobStatistics << "malleable"
                    << ",";
      break;
    case EVOLVING:
      jobStatistics << "evolving"
                    << ",";
      break;
    case ADAPTIVE:
      jobStatistics << "adaptive"
                    << ",";
      break;
    }
    jobStatistics << job->getSubmitTime() << ",";
    jobStatistics << job->getStartTime() << ",";
    jobStatistics << job->getEndTime() << ",";
    jobStatistics << job->getWaitTime() << ",";
    jobStatistics << job->getMakespan() << ",";
    jobStatistics << job->getTurnaroundTime() << ",";
    if (job->getState() == COMPLETED) {
      jobStatistics << "completed" << std::endl;
    } else if (job->getState() == KILLED) {
      jobStatistics << "killed" << std::endl;
    } else {
      xbt_die("Invalid final job status");
    }
  }
}
