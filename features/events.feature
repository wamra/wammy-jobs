Feature: Worker events and output files
  A worker that dies, never starts or stops with an error is recorded as one
  short line. The full text of a crashed worker stays in its own output file.

  Rule: A crash is recorded once, by the next worker

    @id:SCN-034 @test:TestCrashIsRecorded
    Scenario: Nothing is recorded until another worker looks
      Given a worker that crashed while running a job
      When no other worker has run yet
      Then the queue has no events

    @id:SCN-035 @test:TestCrashIsRecorded
    Scenario: The next worker records the crash with the last line the worker printed
      Given a worker that crashed while running a job and printed "crash at claimed"
      When another worker runs twice
      Then exactly one crash event is recorded
      And its summary is "crash at claimed"
      And it names the worker and its output file

    @id:SCN-036 @test:TestCrashIsRecorded
    Scenario: The crashed run is marked and the job runs again
      Given a worker that crashed while running a job and printed "crash at claimed"
      When another worker runs
      Then the first run of the job ended as "crashed"
      And the error of that run contains "crash at claimed"
      And the job is done

    @id:SCN-037 @test:TestCrashIsRecorded
    Scenario: The full text stays in the output file
      Given a worker that crashed while running a job and printed "crash at claimed"
      When another worker records the crash
      Then the output file of the crashed worker still contains "crash at claimed"

    @id:SCN-038 @test:TestCrashIsRecordedOnce
    Scenario: Twenty workers that find the same dead worker record one crash
      Given a worker that crashed while running a job
      And 40 more jobs are queued
      When 20 workers run at the same time
      Then exactly one crash event is recorded
      And the crashed job is done

  Rule: Workers that never start or stop badly are recorded

    @id:SCN-039 @test:TestFailedStartIsRecorded
    Scenario: A worker that printed a panic and never reached the queue is recorded as failed to start
      Given a worker command that prints "panic: broken worker" and exits before opening the queue
      And a job was added to start it
      And more than the start grace period has passed
      When a worker runs twice
      Then exactly one failed-to-start event is recorded
      And its summary is "panic: broken worker"
      And it names no worker
      And the job is done

    @id:SCN-040 @test:TestSpawnFailureIsRecorded
    Scenario: A worker command that cannot be started is recorded
      Given a worker command that names a program that does not exist
      When a job is added
      Then the add reports an error
      And exactly one failed-to-start event is recorded
      And its summary names the missing program

    @id:SCN-041 @test:TestWorkerErrorIsRecorded
    Scenario: A worker that stops with an error records a stopped event
      Given a queue whose run history table is missing
      And a queued job
      When a worker runs
      Then the worker returns an error
      And exactly one stopped event is recorded
      And its summary mentions the run history table
      And it names the worker and has no output file

  Rule: Events are trimmed with the history

    @id:SCN-042 @test:TestEventsAreTrimmedWithHistory
    Scenario: An event older than the history period is removed
      Given a queue with a crash event recorded now
      And 15 days pass
      When a worker runs
      Then the queue has no events

  Rule: The summary is one line

    @id:SCN-043 @test:TestSummarize
    Scenario Outline: The summary line is chosen from what the worker printed
      Given a worker that printed <printed>
      When the summary of the output is taken
      Then the summary is <summary>

      Examples:
        | printed                                                   | summary                                          |
        | nothing                                                   | empty                                            |
        | "one" followed by blank lines                             | "one"                                            |
        | three lines ending in "last line"                         | "last line"                                      |
        | a "panic: nil map" line followed by a goroutine trace     | "panic: nil map"                                 |
        | "panic: first [recovered]" then an indented "panic: second" | "panic: second"                                  |
        | a fatal error deadlock line followed by a goroutine trace | "fatal error: all goroutines are asleep - deadlock!" |
        | one line of 300 characters                                | its first 200 characters                         |

  Rule: Each spawned worker has its own output file

    @id:SCN-044 @test:TestCleanWorkerLeavesNoOutput
    Scenario: A worker that leaves in good order leaves no output
      Given a queue that starts a worker when a job is added
      When the job is done and the worker leaves
      Then its output file is gone or empty
      And no worker remains registered
      And no shared log file exists

    @id:SCN-045 @test:TestCrashedWorkerLeavesItsOutput
    Scenario: A crashed worker leaves what it printed and its run points to the file
      Given a queue that starts a worker when a job is added
      And the worker crashes while running the job after printing "crash at claimed"
      When the output of the worker is read
      Then it contains "crash at claimed"
      And the run of the job names that file as its log

    @id:SCN-046 @test:TestOldOutputIsSwept
    Scenario Outline: A worker sweeps output files by age and content
      Given an output file that is <file>
      When a job is added and its worker has finished it
      Then the file is <result>

      Examples:
        | file                                         | result  |
        | 15 days old and holds text                   | removed |
        | 1 hour old and holds text                    | kept    |
        | 1 hour old and empty                         | removed |
        | just created and empty                       | kept    |
        | not a worker output, 400 days old and empty  | kept    |

    @id:SCN-047 @test:TestSweepSparesARunningWorker
    Scenario: A sweep spares the empty, old output file of a running worker
      Given a worker that is running a job and has printed nothing
      And its output file is 400 days old
      When the output files are swept
      Then the output file of the running worker is kept

    @id:SCN-048 @test:TestOutputFilesAreCapped
    Scenario: At most 20 output files are kept and the newest stays
      Given 50 output files of crashed workers, all holding text
      When the output files are swept
      Then 20 files are kept
      And the newest file is among them
