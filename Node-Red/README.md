## Group number: 1

## Group members

- Riccardo Passolunghi (10845219)
- Andrea Giovanelli (10830176)
- Shaan Vashisht (10846644)

## Description of message flows

### Input Assumptions
- Input messages have a *msg.topic* field indicating which room the message is directed to (["A"|"B"|"all"] or "report" for REPORT messages).
- REPORT messages have a *msg.doREPORT* field set to true.
- RESET messages have a *msg.doRST* field set to true.
- SAMPLE messages have the reading value in the payload.

### Flow Description
#### SET LIMIT Msg
Received by Set Global LIMIT node that sets the global variable *limit* to the payload of the message. *limit* must be a global variable as it is set in the Configuration flow but used in the Monitoring flow (starting value 0).

All the following messages are received by the switch nodes that routes them to the appropriate node based on the *topic* field.
#### RESET Msg
Received by the switch node that routes it based on the *topic* field either to the appropriate room monitor or to all monitors.
The monitor resets its *streak* context variable and forwards the message to the Reporter.
For single-room RSTs, the Reporter resets its context variable for that room's last reading. For all-room RSTs, the Reporter resets the last readings for all rooms and its own *alerts* context variable.

#### SAMPLE Msg
The monitor reads the *payload* value. If it exceeds the limit it increments its *streak* context variable. If the *streak* matches the *ALARM_THRESH* it sends and alarm message to the MQTT out, debug and Reporter nodes with *debug* set to a formatted string and *payload* containing the alarm parameters. If no alarm is sent, the message is only forwarded to the Reporter.
The Reporter sets its context variable for the room's latest reading to the value contained in the message and, if it was an alert message, it increments its *alerts* context variable.

#### REPORT Msg
The Reporter compiles a report using its context variables and sends a message with a formatted string in the *debug* field and the report parameters in the payload to the MQTT out and debug nodes.

## Extensions 
