Feature: Wanted behaviour not yet built
  These scenarios describe behaviour that is wanted and has no test yet.

  Rule: Wanted behaviour

    @id:SCN-068 @pending
    Scenario: Jobs still queued get a successor worker when a worker is stopped or fails
      Given a worker that leaves jobs still queued
      When the worker is stopped or ends with an error
      Then a successor worker is started for the queued jobs
