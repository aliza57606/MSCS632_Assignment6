import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public class DataProcessingSystem {
    record Task(int id, int value) {}
    record Result(int id, String status, int value) {}

    // All tasks are submitted before workers start; null means the queue is drained.
    static class TaskQueue {
        private final Queue<Task> tasks = new ArrayDeque<>();
        synchronized void addTask(Task task) { tasks.add(task); }
        synchronized Task getTask() { return tasks.poll(); }
    }

    static void worker(TaskQueue queue, List<Result> results) {
        String name = Thread.currentThread().getName();
        System.out.println(name + " started");
        try {
            Task task;
            while ((task = queue.getTask()) != null) {
                try {
                    Thread.sleep(80);
                    if (task.value() < 0) throw new IllegalArgumentException("negative input");
                    results.add(new Result(task.id(), "OK", task.value() * task.value()));
                    System.out.println(name + " completed task " + task.id());
                } catch (IllegalArgumentException e) {
                    results.add(new Result(task.id(), "ERROR", 0));
                    System.err.println(name + " task " + task.id() + ": " + e.getMessage());
                } catch (InterruptedException e) {
                    results.add(new Result(task.id(), "INTERRUPTED", 0));
                    Thread.currentThread().interrupt();
                    System.err.println(name + " interrupted");
                    break;
                }
            }
        } finally {
            System.out.println(name + " finished");
        }
    }

    public static void main(String[] args) {
        boolean injectError = Arrays.asList(args).contains("--error");
        String output = args.length > 0 && !args[0].equals("--error") ? args[0] : "results.csv";
        TaskQueue queue = new TaskQueue();
        for (int i = 1; i <= 12; i++) queue.addTask(new Task(i, injectError && i == 5 ? -1 : i));
        List<Result> results = Collections.synchronizedList(new ArrayList<>());
        ExecutorService pool = Executors.newFixedThreadPool(3);
        // Futures ensure all workers finish before the shared results are read or saved.
        List<Future<?>> jobs = new ArrayList<>();
        for (int i = 0; i < 3; i++) jobs.add(pool.submit(() -> worker(queue, results)));
        pool.shutdown();
        try {
            for (Future<?> job : jobs) job.get();
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
            System.err.println("Main interrupted; output not saved");
            return;
        } catch (ExecutionException e) {
            pool.shutdownNow();
            System.err.println("Worker failed: " + e.getCause());
            return;
        }
        results.sort(Comparator.comparingInt(Result::id));
        long unique = results.stream().map(Result::id).distinct().count();
        long errors = results.stream().filter(r -> !r.status().equals("OK")).count();
        System.out.printf("Results=%d Unique=%d Errors=%d%n", results.size(), unique, errors);
        if (results.size() != 12 || unique != 12) { System.err.println("Incomplete or duplicate results"); return; }
        List<String> lines = new ArrayList<>();
        lines.add("id,status,value");
        for (Result r : results) lines.add(r.id() + "," + r.status() + "," + r.value());
        try {
            Files.write(Path.of(output), lines);
            System.out.println("Saved " + output);
        } catch (IOException e) {
            System.err.println("File I/O error: " + e.getMessage());
        }
    }
}
