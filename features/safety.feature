Feature: Safety against damaged, planted and shared files
  The queue file, the shared machine file and the folders around them can be
  damaged or tampered with. The host program must carry on and no file outside
  the queue may be created, locked, written or removed.

  Rule: Rows in the files cannot name a file to touch

    @id:SCN-049 @test:TestWorkerRowCannotNameAFile
    Scenario: Planted worker rows cannot make a worker delete, lock or create a file
      Given a queue file with worker rows that name an existing file, an absent file, a folder, a relative path and ids that climb out of the folder
      When a job is added and a worker runs
      Then the job is done
      And the planted rows are removed
      And the existing file is unchanged
      And no absent or relative file is created
      And the workers folder holds only lock files and worker output

    @id:SCN-050 @test:TestMachineRowCannotNameAFile
    Scenario: Planted limit rows cannot make a program create, lock or read a file
      Given a shared machine file with 5 planted holders and 5 planted waiters for the limit "model"
      And their lock paths name an existing file, absent files, a missing folder, a relative path and a folder
      When a job under the limit "model" runs
      Then the job is done
      And the existing file is unchanged
      And no absent file, missing folder or relative path is created

    @id:SCN-051 @test:TestWorkersFolderMustNotBeALink
    Scenario: A workers folder that is a link elsewhere is refused
      Given the workers folder of the queue is a link to another folder
      And a queued job
      When a worker runs
      Then the worker fails
      And nothing is written to the other folder

    @id:SCN-052 @test:TestPlantedLogLinkIsNotFollowed
    Scenario: A link planted where worker output goes is not written through
      Given a 2 MB file that is a year old
      And links to it planted as the shared log and as a worker output file
      And a worker told that the planted link is its output
      When a job is added and a worker runs
      Then the job is done
      And the file behind the links is unchanged

  Rule: A damaged or full database does not stop the host program

    @id:SCN-053 @test:TestDamagedAndFull
    Scenario: A damaged queue file gives an error and no queue
      Given a queue file that is not a database
      When the queue is opened
      Then opening fails
      And no queue is returned

    @id:SCN-054 @test:TestDamagedAndFull
    Scenario: A queue that could not be opened answers every call with unavailable
      Given a queue that could not be opened
      When a job is added or a worker is run on it
      Then each call fails as unavailable
      And closing it gives no error

    @id:SCN-055 @test:TestUpgradeFromFirstSchema
    Scenario: Listing events on a queue that could not be opened is unavailable
      Given a queue that could not be opened
      When its events are listed
      Then the call fails as unavailable

    @id:SCN-056 @test:TestDamagedAndFull
    Scenario: A write to a full database fails with an error
      Given a queue whose database cannot grow
      When a job with a 1 MB argument is added
      Then the add fails with an error

    @id:SCN-057 @test:TestDamagedAndFull
    Scenario: A queue works again once space is available
      Given a queue whose database was full and now has room
      And a job is added
      When a worker runs
      Then the job is done

  Rule: Clock jumps and mixed releases

    @id:SCN-058 @test:TestClockJumps
    Scenario: A running job does not run twice when the clock jumps
      Given a job running and hanging on one worker
      When the clock is set 48 hours ahead, then 96 hours behind, then one year ahead, with another worker run after each change
      Then the job started once
      And it is done when the first worker finishes

    @id:SCN-059 @test:TestOldAndNewShareFiles
    Scenario: An older release works on a newer database and leaves unknown kinds alone
      Given a database that a later release extended with a column and a job of a kind this release does not know
      And a job of a known kind is queued
      When a worker of this release runs
      Then the known job is done
      And the job of the unknown kind is still queued

    @id:SCN-060 @test:TestOldAndNewShareFiles
    Scenario: A database that says it needs a newer release is refused
      Given a database that records a minimum reader release higher than this one
      When the queue is opened
      Then opening fails because the database is from a newer incompatible release

    @id:SCN-061 @test:TestUpgradeFromFirstSchema
    Scenario: A database from the first release gains the events table and keeps its jobs
      Given a database made by the first release with one queued job
      And it has no events table
      When the queue is opened and a worker runs
      Then the database is at the latest schema version
      And the old job ran to the end
      And no event is recorded

  Rule: Lock files

    @id:SCN-062 @test:TestSecondHandleIsRefusedUntilRelease
    Scenario: A second hold on a lock file is refused until the first is released
      Given a lock file held by one handle
      When a second handle tries to hold it
      Then the second hold is refused as locked
      And after the first is released it can be held again
      And the lock file is not removed

    @id:SCN-063 @test:TestOtherProcessHoldsTheLock
    Scenario: A lock held by another process is refused, and free when that process exits
      Given a lock file held by another process
      When this process tries to hold it
      Then the hold is refused as locked
      And after the other process exits it can be held

    @id:SCN-064 @test:TestSymlinkedLockFileIsRefused
    Scenario: A lock file that is a link is refused and its target is not created
      Given a lock file that is a link to a file that does not exist
      When a hold on it is tried
      Then it is refused as a link
      And the target is not created

    @id:SCN-065 @test:TestProbe
    Scenario: Probing a missing lock file reports it missing and does not create it
      Given a lock file that does not exist
      When it is probed
      Then it is reported as missing
      And it is still absent

    @id:SCN-066 @test:TestProbe
    Scenario: Probing tells a held lock from a free one and leaves it free for its owner
      Given a lock file held by a handle
      When it is probed before and after the handle is released
      Then it is reported held and then free
      And it can be held again afterwards

    @id:SCN-067 @test:TestProbe
    Scenario: Probing a folder or a link is refused
      Given a folder and a link to a lock file
      When each is probed
      Then probing the folder gives an error
      And probing the link is refused as a link
