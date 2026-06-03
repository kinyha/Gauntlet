package com.gauntlet.dashboard.web;

import com.gauntlet.dashboard.model.MarketState;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** Serves the dashboard page and the SSE stream. */
@Controller
public class DashboardController {

    private final SseEmitters emitters;
    private final MarketState state;

    public DashboardController(SseEmitters emitters, MarketState state) {
        this.emitters = emitters;
        this.state = state;
    }

    @GetMapping("/")
    public String index() {
        return "index";
    }

    @GetMapping(path = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @ResponseBody
    public SseEmitter stream() {
        SseEmitter emitter = emitters.add();
        // Seed the freshly opened page with the current state.
        if (state.book() != null) {
            emitters.sendTo(emitter, "book", state.book());
        }
        emitters.sendTo(emitter, "leaderboard", state.leaderboard());
        emitters.sendTo(emitter, "trades", state.recentTrades());
        return emitter;
    }
}
