package example.cqrs;

import java.io.PrintStream;
import java.time.Clock;
import java.time.Duration;

public final class Main {

    public static void main(String[] args) throws InterruptedException {
        int status = run(Settings.local(), System.out);
        if (status != 0) {
            System.exit(status);
        }
    }

    /** Returns the process exit status: 0 on success, 1 if the stores differ, 2 without infrastructure. */
    static int run(Settings settings, PrintStream out) throws InterruptedException {
        try (var app = new Application(settings, Clock.systemUTC())) {
            return new Demo(app, out, Duration.ofSeconds(30)).run();
        } catch (InfrastructureException e) {
            out.println(e.getMessage());
            out.println("Start the databases and Kafka first:  docker compose up -d --wait");
            return 2;
        }
    }
}
