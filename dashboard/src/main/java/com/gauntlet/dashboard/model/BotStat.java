package com.gauntlet.dashboard.model;

/** A single row of the leaderboard. */
public record BotStat(
        String botId,
        double cash,
        long position,
        double pnl
) {
}
