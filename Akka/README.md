# Evaluation lab - Akka

## Group number: 11

## Group members

- Andrea Barchiesi 10891004
- Andrea Giovanelli 10830176
- Lucrezia Comi 10827960

## Description of message flows


The clients send Record or Report messages to the coordinator, if the message of the script is a Report, we expect a reply from the coordinator, so we used an Ask pattern.
If instead the message is a Record, we just use `tell()`.

The coordinator dispatches the Record messages to the relative workers, if it receives a Report message we used the Ask pattern again (as we are waiting for two results from the workers) and when we have collected both the results, we compute the count and sum and send those to the client with a `ReportReplyMessage`. As we used the Ask pattern, it is not necessary to stash messages received while waiting for the reply from the workers.

The workers receive Record and Report messages: if the message is a Record, we just update our worker's attributes, if the message is a Report we use `scheduleOnce()` to simulate processing and send count and sum to the coordinator, if the reset attribute of the message is true we used a `SupervisorStrategy` to restart both workers.

