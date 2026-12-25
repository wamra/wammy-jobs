Feature: Shared limits
  Jobs of a kind can share a named limit across every program on the machine.
  Holders take turns, dead holders are removed and urgent work gets ahead.

  Rule: Limits are shared and survive dead holders

    @id:SCN-019 @test:TestLimitFreedWhenHolderDies
    Scenario: Two jobs never hold a limit of one at the same time
      Given a job holding the limit "model" in one worker
      And a job waiting for the limit "model" in another queue on the machine
      When 200 milliseconds pass
      Then the waiting job has not started

    @id:SCN-020 @test:TestLimitFreedWhenHolderDies
    Scenario: The next job gets the limit when its holder is killed
      Given a job holding the limit "model" in one worker
      And a job waiting for the limit "model" in another queue on the machine
      When the holder's worker is killed
      Then the waiting job runs to the end

  Rule: Limits can space out starts

    @id:SCN-021 @test:TestRateLimit
    Scenario: A limit with a minimum time between starts spaces three jobs apart
      Given a limit "api" that allows a start every 150 milliseconds
      And 3 queued jobs of a kind under the limit "api"
      When a worker runs
      Then the 3 jobs start
      And the last start is at least 280 milliseconds after the first

  Rule: Waiting for a limit never hides other work

    @id:SCN-022 @test:TestBlockedLimitDoesNotHideOtherJobs
    Scenario: A job with no limit runs while 60 urgent jobs wait on a full limit
      Given a limit "full" that another live program holds
      And 60 queued jobs of high priority under the limit "full"
      And one queued job with no limit
      When a worker runs
      Then the job with no limit runs
      And no job under the limit "full" runs

  Rule: A long job gives way without starving

    @id:SCN-023 @test:TestGiveWayWithoutStarving
    Scenario Outline: A long job gives way to urgent work and still finishes
      Given a long job under the limit "model" that can give way and resume
      And urgent jobs under the same limit keep arriving in <place>
      When workers run
      Then the long job gave way at least once
      And at least one urgent job ran while it stood aside
      And the long job finishes
      And giving way used no attempt

      Examples:
        | place         |
        | the same queue |
        | another queue  |
