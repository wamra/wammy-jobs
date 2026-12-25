Feature: Retries, cancel and recovery
  Failed jobs are retried a limited number of times. Jobs can be paused,
  cancelled and followed through their progress.

  Rule: Errors and panics are retried, then fail

    @id:SCN-024 @test:TestRetryFailCancelAndPause
    Scenario: A job that panics is retried until its attempts run out
      Given a queue with one job of a kind that allows 2 attempts and always panics
      When a worker runs
      Then the handler ran 2 times
      And the job is failed
      And its runs ended as "retry", "failed"

    @id:SCN-025 @test:TestRetryFailCancelAndPause
    Scenario: A paused kind does not run
      Given a failed job of the kind "bad"
      And the kind "bad" is paused
      And the job is retried
      When a worker runs
      Then the job does not run

    @id:SCN-026 @test:TestRetryFailCancelAndPause
    Scenario: A queued job can be cancelled
      Given a queued job
      When the job is cancelled
      Then the cancel is accepted

    @id:SCN-027 @test:TestRetryFailCancelAndPause
    Scenario: A job that is already cancelled cannot be cancelled again
      Given a cancelled job
      When the job is cancelled
      Then the cancel is refused because of the job's state

    @id:SCN-028 @test:TestRetryFailCancelAndPause
    Scenario: Cancelling a job that does not exist is refused
      Given a queue with no jobs
      When the job 999 is cancelled
      Then the cancel is refused because no such job exists

  Rule: A retry and a queued duplicate become one job

    @id:SCN-029 @test:TestRetryMergesWithQueuedDuplicate
    Scenario: A failed job and a duplicate added during its run become one job
      Given a running job with the key "k" that will fail
      And a duplicate with the key "k" and newer arguments is added during the run
      When a worker runs on until nothing is due
      Then the job runs first with its old arguments and then with the newer ones
      And exactly one job exists
      And it keeps the older id
      And it is done after 2 attempts

  Rule: Progress and cancellation of a running job

    @id:SCN-030 @test:TestCancelRunningAndProgress
    Scenario: A running job reports its progress
      Given a running job that reports 3 of 10 done
      When the job is read
      Then it shows 3 done of 10

    @id:SCN-031 @test:TestCancelRunningAndProgress
    Scenario: Cancelling a running job stops it
      Given a running job that ends when it is told to stop
      When the job is cancelled
      Then the job is cancelled
      And the worker returns without error

  Rule: Errors that are nil stay nil

    @id:SCN-032 @test:TestNilErrorsStayNil
    Scenario: Marking no error as waiting or permanent gives no error
      Given no error
      When it is marked as waiting or as permanent
      Then the result is still no error

  Rule: Recovery respects each kind's attempts

    @id:SCN-033 @test:TestRecoveryKeepsTheKindsMaxAttempts
    Scenario: A job left running by a dead worker is failed when it has used its attempts
      Given a job of a kind that allows 1 attempt
      And the job was left running with 1 attempt used by a worker that died
      When a worker that does not know the kind runs
      Then the job is failed
