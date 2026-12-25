Feature: Workers
  Workers claim jobs, run them and leave when nothing is due.
  A worker that dies leaves its job to be found and run again.

  Rule: Every job is claimed once

    @id:SCN-010 @test:TestNoJobClaimedTwice
    Scenario: Twenty simultaneous workers never start the same job twice
      Given a queue with 200 queued jobs
      When 20 workers run at the same time
      Then 200 distinct jobs have started
      And all 200 jobs are done

  Rule: A worker that dies leaves its job to be run again

    @id:SCN-011 @test:TestWorkerKilledAtEveryStep
    Scenario Outline: A worker killed at a step leaves a job that is found again
      Given a queue with one job under a shared limit
      And a worker that is killed at the step "<step>"
      When another worker runs
      Then the job is done
      And the handler finished <finishes> time(s)

      Examples:
        | step       | finishes |
        | registered | 1        |
        | limit      | 1        |
        | claimed    | 1        |
        | ran        | 2        |
        | recording  | 2        |
        | recorded   | 1        |
        | leaving    | 1        |

    @id:SCN-012 @test:TestJobThatKillsItsWorkerGivesUp
    Scenario: A job that kills its worker every time is failed after five attempts
      Given a queue with one job
      And 5 workers in a row are killed while running it
      When a worker runs
      Then the job is failed
      And it used 5 attempts

    @id:SCN-013 @test:TestJobAddedWhileWorkerLeaves
    Scenario: Jobs added as the last worker leaves are still run
      Given a queue that starts a worker when a job is added and none is running
      When 60 jobs are added at random short intervals
      Then every job is done

  Rule: A run that no longer owns its job is refused

    @id:SCN-014 @test:TestStaleRunIsRefused
    Scenario: An old run that reports after another worker took over is refused
      Given a job running on a worker that is then judged dead
      And another worker has run the job to done
      When the old run saves a checkpoint and returns an error
      Then the save is refused as lost
      And the job stays done
      And the error of the old run is not recorded

  Rule: Stopping and waiting do not use an attempt

    @id:SCN-015 @test:TestStopAndWaitKeepTheAttempt
    Scenario: A stop request puts the running job back without using an attempt
      Given a queue with one job of a kind that allows 1 attempt
      And the job is running
      When the worker is stopped
      Then the job is queued
      And the job has used 0 attempts

    @id:SCN-016 @test:TestStopAndWaitKeepTheAttempt
    Scenario: A job that asks to wait is tried again without using an attempt
      Given a queue with one job of a kind that allows 1 attempt
      And the job was stopped once and then asks to wait a millisecond
      When a worker runs
      Then the job is done
      And it used 1 attempt
      And its runs ended as "stopped", "waiting", "done"

  Rule: Workers outlive the program that started them

    @id:SCN-017 @test:TestWorkerOutlivesTheHook
    Scenario: A program that adds a job exits without waiting for the spawned worker
      Given a queue that starts a worker when a job is added
      When a program adds a job that takes 1.5 seconds and exits
      Then the program exits before the job ends
      And the detached worker finishes the job

    @id:SCN-018 @test:TestStoppingWorkerDoesNotCount
    Scenario: A worker that is stopping no longer counts as available for new jobs
      Given a worker running a long job
      When the worker is stopped
      Then the worker advertises no kinds while the job finishes
      And the worker returns without error
