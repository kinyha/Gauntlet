package com.gauntlet.dashboard.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Registry of active SSE connections; broadcasts named JSON events to all browsers. */
@Component
public class SseEmitters {

    private static final Logger log = LoggerFactory.getLogger(SseEmitters.class);

    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();
    private final ObjectMapper mapper;

    public SseEmitters(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public SseEmitter add() {
        SseEmitter emitter = new SseEmitter(0L); // never time out
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        emitters.add(emitter);
        return emitter;
    }

    /** Sends a single event to one client (used to seed a freshly connected page). */
    public void sendTo(SseEmitter emitter, String event, Object payload) {
        try {
            emitter.send(SseEmitter.event().name(event).data(toJson(payload)));
        } catch (IOException ex) {
            emitters.remove(emitter);
        }
    }

    /** Broadcasts a named event to all connected clients. */
    public void broadcast(String event, Object payload) {
        String json = toJson(payload);
        if (json == null) {
            return;
        }
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name(event).data(json));
            } catch (IOException ex) {
                emitters.remove(emitter);
            }
        }
    }

    private String toJson(Object payload) {
        try {
            return mapper.writeValueAsString(payload);
        } catch (Exception ex) {
            log.warn("failed to serialize SSE payload", ex);
            return null;
        }
    }
}
