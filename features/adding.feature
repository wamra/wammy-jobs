Feature: Adding jobs
  Programs add jobs to a durable queue and return at once.
  Jobs with the same key merge, bursts settle into one run,
  and finished work is trimmed from the history.

  Rule: Jobs with the same key merge

    @id:SCN-001 @test:TestConcurrentAddsMergeIntoOne
    Scenario: Fifty simultaneous adds with one key leave a single queued job
      Given a queue with no jobs
      When 50 programs each add a job with the key "same" 3 times at the same moment
      Then the queue holds exactly one job
      And that job is queued

    @id:SCN-002 @test:Example
    Scenario: A second add with the same key is reported as merged
      Given a queue with no jobs
      When the same key "cat.png" is added twice
      Then the first add is reported as not merged
      And the second add is reported as merged
      And the job runs once when a worker runs

  Rule: A burst of adds settles into one run

    @id:SCN-003 @test:TestSettleTurnsABurstIntoOneRun
    Scenario: Ten quick adds with a settle delay produce one run
      Given a queue with no jobs
      When 10 adds with the key "repo" and a settle delay of 100 milliseconds arrive in quick succession
      Then the job is still queued
      And after a worker runs the job has run once

    @id:SCN-004 @test:TestSettleHasAMaximumWait
    Scenario: A steady stream of adds cannot postpone the run beyond the maximum wait
      Given a queue with no jobs
      When 5 adds with the key "k", a settle delay of 1 second and a maximum wait of 2.5 seconds arrive 900 milliseconds apart
      Then the run is due no later than 2.5 seconds after the first add

  Rule: Priority and chains order the work

    @id:SCN-005 @test:TestPriorityAndChain
    Scenario: A higher priority kind runs before a lower one
      Given a queue with a kind "low" and a kind "high" of higher priority
      And one job of each kind is queued
      When a worker runs
      Then the "high" job runs before the "low" job

    @id:SCN-006 @test:TestPriorityAndChain
    Scenario: A done job queues its chained kind with the same arguments
      Given a kind "high" chained to a kind "after" of the highest priority
      And a "high" job is queued
      When a worker runs
      Then an "after" job runs with the arguments of the "high" job
      And it runs before any lower priority job

    @id:SCN-007 @test:TestMissingChainedKindIsRefused
    Scenario: A worker refuses to start when a chained kind is not registered
      Given a kind "a" chained to a kind "b" that has no handler
      When a worker runs
      Then the worker fails with an unknown kind error

  Rule: History and queue list

    @id:SCN-008 @test:TestHistoryAndQueueList
    Scenario: A finished job older than the history period is removed by the next worker
      Given a queue with a job that is done
      And 15 days pass
      When a worker runs
      Then the job no longer exists

    @id:SCN-009 @test:TestHistoryAndQueueList
    Scenario: The machine lists a queue with its owner and path
      Given a queue owned by "demo"
      When the queues of the machine are listed
      Then exactly one queue is listed
      And it shows the owner "demo" and the path of the queue
