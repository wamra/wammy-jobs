Feature: The shared machine file
  Limits are kept in one file for the whole machine. A queue does not depend
  on it to open, and a damaged one is set aside and made again.

  Rule: A damaged shared file is set aside and rebuilt

    @id:SCN-077 @test:TestDamagedSharedFileIsSetAside
    Scenario: A queue opens and works when the shared file is damaged
      Given a shared machine file that is not a database
      When a queue is opened and a worker runs a job with no limit
      Then the job is done
      And the damaged file is set aside under a new name with its content unchanged
      And exactly one shared file rebuilt event is recorded
      And the new shared file lists the queue

    @id:SCN-078 @test:TestDamagedSharedFileIsRebuiltForALimit
    Scenario: A job under a limit runs after the shared file is damaged
      Given an open queue
      And the shared machine file is then damaged
      When a job under the limit "model" is added and a worker runs
      Then the job is done
      And exactly one file is set aside
      And exactly one shared file rebuilt event is recorded

    @id:SCN-079 @test:TestDamagedSharedFileIsRebuiltForALimit
    Scenario: A rebuilt shared file is not set aside again
      Given a shared machine file that was rebuilt
      When another job under the limit "model" is added and a worker runs
      Then the job is done
      And still exactly one file is set aside

    @id:SCN-080 @test:TestDamagedSharedFileIsSetAsideOnce
    Scenario: Eight queues that find the damaged file at once set it aside once
      Given a shared machine file that is not a database
      When 8 queues are opened at the same moment and each runs a job under the limit "model"
      Then all 8 jobs are done
      And exactly one file is set aside

  Rule: A busy shared file does not hold up a queue

    @id:SCN-081 @test:TestBusySharedFileDoesNotHoldUpOpen
    Scenario: A queue opens and runs a job while another program holds the shared file
      Given another program is writing to the shared machine file
      When a queue is opened and a worker runs a job with no limit
      Then the job is done within 3 seconds
      And no file is set aside

  Rule: A program keeps up with the shared file

    @id:SCN-082 @test:TestSharedFileDamagedWhileOpenCostsNoJob
    Scenario: No job fails when the shared file is overwritten while a program has it open
      Given a queue that has run a job under the limit "model"
      And the shared machine file is then damaged
      When another job under the limit "model" runs, and a third after the queue is opened again
      Then both jobs are done
      And at most one file is set aside

    @id:SCN-083 @test:TestDamageReportedByAQueryIsRetriedOnce
    Scenario: A healthy shared file is not set aside when one query reports damage
      Given a queue with the shared machine file open
      When a query on the shared file reports damage once
      Then the query is run once more and succeeds
      And no file is set aside

    @id:SCN-084 @test:TestProgramFollowsARebuiltSharedFile
    Scenario: A program moves to the new shared file after another program set the old one aside
      Given a program that holds the shared machine file open
      And another program set that file aside and holds the limit "model" in the new one
      When the first program runs a job under the limit "model"
      Then the job does not start while the limit is held
      And it runs once the limit is free

    @id:SCN-085 @test:TestSetAsideFilesAreCapped
    Scenario: Only the newest 3 damaged files are kept
      Given the shared machine file is damaged and set aside 6 times
      When the files beside it are counted
      Then 3 files set aside remain
