package com.example.sse_demo;

import java.time.LocalTime;

import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;

import reactor.core.publisher.Flux;

@RestController
public class SseController {
@GetMapping(path = "/stream-flux", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
	public Flux<String> streamFlux() {
		return Flux.interval(Duration.ofSeconds(5))
				.map(sequence -> "Flux - " + LocalTime.now().toString());
	}

	@GetMapping(path = "/stream-sse", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
	public Flux<ServerSentEvent<String>> streamSse() {
		return Flux.interval(Duration.ofSeconds(5))
				.map(sequence -> ServerSentEvent.<String> builder()
				.id(String.valueOf(sequence))
				.event("periodic-event")
				.data("SSE - " + LocalTime.now().toString())
				.build());
	}
}