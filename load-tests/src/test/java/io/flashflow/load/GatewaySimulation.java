package io.flashflow.load;

import static io.gatling.javaapi.core.CoreDsl.*;
import static io.gatling.javaapi.http.HttpDsl.*;

import io.gatling.javaapi.core.Simulation;

/** Reuse a test sale and signed test customer supplied by the local fixture script. */
public class GatewaySimulation extends Simulation {
    public GatewaySimulation() {
        var client =
                http.baseUrl(
                                System.getenv()
                                        .getOrDefault("FLASHFLOW_URL", "http://localhost:18080"))
                        .header("Authorization", "Bearer " + System.getenv("BUYER_TOKEN"));
        String sale = "/v1/sales/" + System.getenv("SALE_ID");
        var browse = exec(http("Sale details").get(sale).check(status().in(200, 429)));
        var queue = exec(http("Join hot sale").post(sale + "/queue").check(status().in(202, 429)));
        var buyers = scenario("Hot sale traffic").exec(browse).exec(queue);
        var burst = scenario("Boundary burst").exec(browse);
        var sustained = scenario("Sustained reads").exec(browse);
        setUp(
                        buyers.injectClosed(constantConcurrentUsers(5).during(5)),
                        burst.injectOpen(atOnceUsers(100)),
                        sustained.injectOpen(constantUsersPerSec(20).during(10)))
                .protocols(client);
    }
}
