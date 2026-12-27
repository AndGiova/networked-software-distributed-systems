package com.lab.evaluation26;

import akka.actor.AbstractActor;
import akka.actor.Props;

import java.time.Duration;

public class CounterWorkerActor extends AbstractActor {
	private final int workerId;
    private int count = 0;
    private int sum = 0;

    private static final Duration PROCESSING = Duration.ofMillis(500);


    public CounterWorkerActor(int workerId) {
		this.workerId = workerId;
	}

	public static Props props(int workerId) {
		return Props.create(CounterWorkerActor.class, () -> new CounterWorkerActor(workerId));
	}

	@Override
	public Receive createReceive() {
		return receiveBuilder().match(ReportMsg.class, this::onReportMsg).match(RecordMsg.class, this::onRecordMsg).build();
	}

    private void onRecordMsg(RecordMsg recordMsg) {
        System.out.println("[WORKER"+ workerId +"] Received RecordMsg: " + recordMsg);
        this.count++;
        this.sum+= recordMsg.getValue();
    }

    private void onReportMsg(ReportMsg reportMsg) throws Exception {

        System.out.println("[WORKER"+ workerId +"] Received ReportMsg: " + reportMsg);

        int count = this.count;
        int sum = this.sum;

        getContext().system().scheduler().scheduleOnce(PROCESSING, sender(), new ReportReplyMsg(count, sum), getContext().dispatcher(), self());

        if(reportMsg.isReset()){
            throw new Exception("Reset is true");
        }
    }
}
