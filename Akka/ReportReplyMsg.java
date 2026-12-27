package com.lab.evaluation26;

public class ReportReplyMsg extends Msg {
    private int count;
    private int sum;

    public ReportReplyMsg(int count, int sum) {
        this.count = count;
        this.sum = sum;
    }

    public int getCount() {
        return count;
    }
    public int getSum() {
        return sum;
    }
}
