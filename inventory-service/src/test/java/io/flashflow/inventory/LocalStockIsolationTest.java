package io.flashflow.inventory;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class LocalStockIsolationTest {
    /** Each replica is initialized from the same one-unit sale snapshot. */
    public static class Replica {
        private int stock = 1;

        synchronized boolean reserve() {
            if (stock == 0) return false;
            stock--;
            return true;
        }

        public static void main(String[] args) {
            var replica = new Replica();
            System.out.println(replica.reserve());
            System.out.println(replica.reserve());
        }
    }

    @Test
    void eachJvmEnforcesOnlyItsOwnCopyOfStock() throws Exception {
        var executable = Path.of(System.getProperty("java.home"), "bin", "java");
        var classes = Path.of(Replica.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var command = new ProcessBuilder(executable.toString(), "-cp", classes.toString(), Replica.class.getName());
        var first = command.start();
        try {
            var second = command.start();
            try {
                for (var process : java.util.List.of(first, second)) {
                    assertTrue(process.waitFor(10, TimeUnit.SECONDS));
                    assertEquals(0, process.exitValue());
                    assertEquals(java.util.List.of("true", "false"), process.inputReader().lines().toList());
                }
            } finally {
                second.destroyForcibly();
            }
        } finally {
            first.destroyForcibly();
        }
    }
}
