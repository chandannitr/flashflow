package io.flashflow.starter;

import static org.assertj.core.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.aop.AopAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.Map;

class FlashGuardContextTest {
    private final ApplicationContextRunner context =
            new ApplicationContextRunner()
                    .withConfiguration(
                            AutoConfigurations.of(
                                    FlashGuardConfiguration.class, AopAutoConfiguration.class));

    @Test
    void disabledConfigurationCreatesNoRegistry() {
        context.withPropertyValues("flashguard.enabled=false")
                .run(c -> assertThat(c).doesNotHaveBean(FlashGuardConfiguration.Registry.class));
    }

    @Test
    void userRegistryWins() {
        var custom = new FlashGuardConfiguration.Registry(Map.of());
        context.withBean(FlashGuardConfiguration.Registry.class, () -> custom)
                .run(
                        c ->
                                assertThat(c.getBean(FlashGuardConfiguration.Registry.class))
                                        .isSameAs(custom));
    }

    public static class Service {
        @RateLimit(key = "#id")
        public String call(String id) {
            return id;
        }

        public String internal(String id) {
            return call(id);
        }
    }

    @Test
    void externalCallsConsumePermitsAndSelfInvocationBypassesProxy() {
        context.withBean(Service.class)
                .withPropertyValues(
                        "flashguard.policies.default.algorithm=FIXED_WINDOW",
                        "flashguard.policies.default.capacity=1",
                        "flashguard.policies.default.window=1h")
                .run(
                        c -> {
                            var service = c.getBean(Service.class);
                            assertThat(service.call("a")).isEqualTo("a");
                            assertThatThrownBy(() -> service.call("a"))
                                    .isInstanceOf(LimitExceeded.class);
                            assertThat(service.internal("a")).isEqualTo("a");
                            assertThat(service.call("b")).isEqualTo("b");
                        });
    }
}
