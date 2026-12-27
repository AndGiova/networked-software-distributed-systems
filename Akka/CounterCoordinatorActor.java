package com.lab.evaluation26;

import akka.actor.*;
import akka.japi.pf.DeciderBuilder;

import java.sql.SQLOutput;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static akka.pattern.Patterns.ask;

public class CounterCoordinatorActor extends AbstractActorWithStash {
	private final Props worker0Props;
	private final Props worker1Props;
	private final ActorRef[] workers = new ActorRef[2];
    private final scala.concurrent.duration.Duration timeout = scala.concurrent.duration.Duration.create(3, TimeUnit.SECONDS);

    private static final SupervisorStrategy strategy = new OneForOneStrategy(1, Duration.ofMinutes(1),
            DeciderBuilder.match(Exception.class, e -> SupervisorStrategy.restart()).build());

    @Override
    public SupervisorStrategy supervisorStrategy() {
        return strategy;
    }


	public CounterCoordinatorActor(Props worker0Props, Props worker1Props) {
		this.worker0Props = worker0Props;
		this.worker1Props = worker1Props;
	}

	public static Props props() {
		return props(CounterWorkerActor.props(0), CounterWorkerActor.props(1));
	}

	public static Props props(Props worker0Props, Props worker1Props) {
		return Props.create(CounterCoordinatorActor.class,
				() -> new CounterCoordinatorActor(worker0Props, worker1Props));
	}

	@Override
	public void preStart() {
		// Create the two workers used by this coordinator
		workers[0] = getContext().actorOf(worker0Props, "worker0");
		workers[1] = getContext().actorOf(worker1Props, "worker1");
	}

	@Override
	public Receive createReceive() {
        return receiveBuilder().match(RecordMsg.class, this::onRecordMsgReady).match(ReportMsg.class, this::onReportMsgReady).build();
	}

    private void onReportMsgReady(ReportMsg reportMsg) {

        System.out.println("[COORDINATOR] Received ReportMsg: " + reportMsg);

        ActorRef requester = sender();

        scala.concurrent.Future<Object> waitingForReply0 = ask(workers[0], reportMsg, 5000);
        scala.concurrent.Future<Object> waitingForReply1 = ask(workers[1], reportMsg, 5000);

        try{
            ReportReplyMsg reply0 = (ReportReplyMsg) waitingForReply0.result(timeout, null);
            ReportReplyMsg reply1 = (ReportReplyMsg) waitingForReply1.result(timeout, null);

            System.out.println("[COORDINATOR] Received both ReportReplyMsg0: " + reply0 + "; ReportReplyMsg1: " + reply1);

            int count = reply0.getCount() + reply1.getCount();
            int sum = reply0.getSum() + reply1.getSum();

            requester.tell(new ReportReplyMsg(count, sum), self());

        } catch (InterruptedException | TimeoutException e) {
            throw new RuntimeException(e);
        }

    }

    private void onRecordMsgReady(RecordMsg recordMsg) {
        if(recordMsg.getKey() % 2 == 0){
            System.out.println("[COORDINATOR] Received RecordMsg: " + recordMsg + ", forwarded to w0");
            workers[0].tell(recordMsg, self());
        }
        else {
            System.out.println("[COORDINATOR] Received RecordMsg: " + recordMsg + ", forwarded to w1");
            workers[1].tell(recordMsg, self());
        }
    }


}
