Feature: Restart and wake
  Jobs do not wait for the next add when a worker ends badly. A worker that
  fails starts a replacement, and a program can wake the queue from any hook.

  Rule: A worker that ends with an error starts a replacement

    @id:SCN-068 @test:TestFailedWorkerStartsASuccessor
    Scenario: Queued jobs are finished after two workers in a row fail
      Given a queue that starts a worker when a job is added
      And the first 2 workers end with an error
      When 5 jobs are added
      Then every job is done
      And exactly 2 workers failed
      And 2 stopped events are recorded

    @id:SCN-069 @test:TestSuccessorsAreCapped
    Scenario: A queue whose workers all fail stops starting them after 3 replacements
      Given a queue that starts a worker when a job is added
      And every worker ends with an error
      When a job is added
      Then 4 workers are started and no more
      And the job is queued
      And each of 3 more adds starts one worker that is not replaced

    @id:SCN-070 @test:TestStoppedWorkerStartsNothing
    Scenario: A worker that is told to stop starts no replacement
      Given a worker running the first of 2 queued jobs
      When the worker is stopped
      Then no worker is started
      And the second job is queued

  Rule: A wake picks up what was left behind

    @id:SCN-071 @test:TestSuccessorsAreCapped
    Scenario: A wake starts a worker again after the replacements ran out
      Given a queued job whose worker and 3 replacements failed
      And workers no longer fail
      When the queue is woken
      Then the job is done
      And failed workers may be replaced again

    @id:SCN-072 @test:TestStoppedWorkerStartsNothing
    Scenario: A wake runs the jobs a stopped worker left
      Given 2 jobs left queued by a worker that was stopped
      When the queue is woken
      Then every job is done

    @id:SCN-073 @test:TestWakeAfterACrash
    Scenario: A wake runs a job left running by a worker that died
      Given a job left running by a worker that crashed
      When the queue is woken
      Then the job is done

    @id:SCN-074 @test:TestWakeAfterACrash
    Scenario: A wake of an empty queue starts nothing
      Given a queue with no jobs
      When the queue is woken
      Then no worker is started

    @id:SCN-075 @test:TestWakeAfterACrash
    Scenario: Waking a queue that could not be opened is unavailable
      Given a queue that could not be opened
      When the queue is woken
      Then the call fails as unavailable

    @id:SCN-076 @test:TestWorkerThatCannotRecordIsReplacedAFewTimes
    Scenario: A worker that cannot write its results is replaced 3 times and no more
      Given a queue whose run history table is missing
      And the queue starts a worker when a job is added
      When a job is added
      Then 4 workers stop with an error and no more
