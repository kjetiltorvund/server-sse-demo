package com.example.sse_demo;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class SseControllerTest {

    private SseController controller;

    @BeforeEach
    void setUp() {
        controller = new SseController();
    }

    @Test
    void testStreamFluxEndpoint() {
        // Test that the streamFlux method returns a flux of strings
        Flux<String> result = controller.streamFlux().take(3);

        // Verify the flux emits 3 values and they start with "Flux - "
        StepVerifier.create(result)
                .assertNext(value -> assertThat(value).startsWith("Flux - "))
                .assertNext(value -> assertThat(value).startsWith("Flux - "))
                .assertNext(value -> assertThat(value).startsWith("Flux - "))
                .verifyComplete();
    }

    @Test
    void testStreamSseEndpoint() {
        // Test that the streamSse method returns ServerSentEvent objects
        Flux<ServerSentEvent<String>> result = controller.streamSse().take(3);

        // Verify the ServerSentEvent structure
        StepVerifier.create(result)
                .assertNext(event -> {
                    assertThat(event.id()).isEqualTo("0");
                    assertThat(event.event()).isEqualTo("periodic-event");
                    assertThat(event.data()).isNotNull();
                    assertThat(event.data()).startsWith("SSE - ");
                })
                .assertNext(event -> {
                    assertThat(event.id()).isEqualTo("1");
                    assertThat(event.event()).isEqualTo("periodic-event");
                    assertThat(event.data()).isNotNull();
                    assertThat(event.data()).startsWith("SSE - ");
                })
                .assertNext(event -> {
                    assertThat(event.id()).isEqualTo("2");
                    assertThat(event.event()).isEqualTo("periodic-event");
                    assertThat(event.data()).isNotNull();
                    assertThat(event.data()).startsWith("SSE - ");
                })
                .verifyComplete();
    }

    @Test
    void testStreamFluxFormat() {
        // Verify the first emitted value contains a valid time format
        Flux<String> result = controller.streamFlux().take(1);

        StepVerifier.create(result)
                .assertNext(value -> {
                    assertThat(value).matches("Flux - \\d{2}:\\d{2}:\\d{2}\\.\\d+");
                })
                .verifyComplete();
    }

    @Test
    void testStreamSseFormat() {
        // Verify the first SSE event has the correct structure and format
        Flux<ServerSentEvent<String>> result = controller.streamSse().take(1);

        StepVerifier.create(result)
                .assertNext(event -> {
                    assertThat(event.id()).isNotNull();
                    assertThat(event.event()).isEqualTo("periodic-event");
                    assertThat(event.data()).matches("SSE - \\d{2}:\\d{2}:\\d{2}\\.\\d+");
                })
                .verifyComplete();
    }

    @Test
    void testStreamFluxInterval() {
        // Test with virtual time to verify the 5-second interval
        StepVerifier.withVirtualTime(() -> controller.streamFlux().take(3))
                .expectSubscription()
                .expectNoEvent(Duration.ofSeconds(5)) // First event after 5 seconds
                .assertNext(value -> assertThat(value).startsWith("Flux - "))
                .expectNoEvent(Duration.ofSeconds(5)) // Second event after another 5 seconds
                .assertNext(value -> assertThat(value).startsWith("Flux - "))
                .expectNoEvent(Duration.ofSeconds(5)) // Third event after another 5 seconds
                .assertNext(value -> assertThat(value).startsWith("Flux - "))
                .verifyComplete();
    }

    @Test
    void testStreamSseInterval() {
        // Test with virtual time to verify the 5-second interval for SSE endpoint
        StepVerifier.withVirtualTime(() -> controller.streamSse().take(2))
                .expectSubscription()
                .expectNoEvent(Duration.ofSeconds(5)) // First event after 5 seconds
                .assertNext(event -> {
                    assertThat(event.id()).isEqualTo("0");
                    assertThat(event.event()).isEqualTo("periodic-event");
                })
                .expectNoEvent(Duration.ofSeconds(5)) // Second event after another 5 seconds
                .assertNext(event -> {
                    assertThat(event.id()).isEqualTo("1");
                    assertThat(event.event()).isEqualTo("periodic-event");
                })
                .verifyComplete();
    }
}
