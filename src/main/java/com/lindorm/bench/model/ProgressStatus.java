package com.lindorm.bench.model;

import java.util.ArrayList;
import java.util.List;

public class ProgressStatus {
    private boolean running = false;
    private int progressPercent = 0;
    private String currentStage = "Idle";
    private List<String> logs = new ArrayList<>();
    private List<BenchmarkResult> results = new ArrayList<>();
    private String errorMessage;

    public ProgressStatus() {}

    public boolean isRunning() { return running; }
    public void setRunning(boolean running) { this.running = running; }

    public int getProgressPercent() { return progressPercent; }
    public void setProgressPercent(int progressPercent) { this.progressPercent = progressPercent; }

    public String getCurrentStage() { return currentStage; }
    public void setCurrentStage(String currentStage) { this.currentStage = currentStage; }

    public List<String> getLogs() { return logs; }
    public void setLogs(List<String> logs) { this.logs = logs; }

    public List<BenchmarkResult> getResults() { return results; }
    public void setResults(List<BenchmarkResult> results) { this.results = results; }

    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }

    public synchronized void addLog(String log) {
        this.logs.add(log);
    }
}
