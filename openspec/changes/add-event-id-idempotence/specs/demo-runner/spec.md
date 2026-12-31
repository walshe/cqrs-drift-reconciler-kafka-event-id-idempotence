## ADDED Requirements

### Requirement: Local infrastructure
The project SHALL provide a single documented command that starts everything the demo needs and waits until it is ready. Services MUST be reachable only from the local machine and MUST NOT use the same ports as the sibling project.

#### Scenario: Both projects at once
- **WHEN** the infrastructure of this project and of the sibling are both started
- **THEN** both become ready

#### Scenario: Infrastructure is not running
- **WHEN** the demo is started without the infrastructure
- **THEN** it exits with a non-zero status and a message explaining how to start it

### Requirement: Scripted demo
The application SHALL run a console demo from a single documented command, showing the totals of both stores before and after each step:

- normal propagation
- every event delivered a second time, with no effect
- an event repaired while the consumer is stopped, whose late copy has no effect
- an event lost because the offsets were moved past it
- an event that ends up in the dead-letter topic
- a read total edited directly in the database

#### Scenario: Successful run
- **WHEN** the documented command is run
- **THEN** each step behaves as described, the stores match, and the exit status is 0

#### Scenario: Repeated run
- **WHEN** the demo is run again without resetting the infrastructure
- **THEN** it completes successfully

#### Scenario: Stores do not converge
- **WHEN** the stores still differ at the end
- **THEN** the remaining drift is reported and the exit status is non-zero
