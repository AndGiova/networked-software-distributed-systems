# Evaluation lab - Contiki-NG

## Group number: 29

## Group members

- Student 1 Andrea Giovanelli
- Student 2 Mattia Formento
- Student 3 Christopher Amadra Titus

## Solution description

We used a struct for the exchanging messages with two integers.
CLIENTS:
sending the message the first integer refers to the type of operation it makes (0 = push, 1 = pull) and the second integer is 0 (default value in case is client_pull) or a value (client_push).
SERVER:
sending the message the first integer refers to the operation result (1=done, 0=client suspends) and the second integer is 0 (default value in case it responds to a PUSH) or the value of the buffer (in case of a PULL request).
The two clients waits for a timer to expire (operation_timer), when expires they send the pull request (client_pull) or push request (client_push).
The clients receiving response 0 (client suspend) they stop the timer, when receiving reply 1 (done) they start the timer.
