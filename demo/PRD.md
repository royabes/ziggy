# Habit Tracker — Product Requirements Document

## Overview

A single-page habit tracker web application built as a live demonstration of the Ziggy dashboard. The app runs entirely in-browser with localStorage persistence — no backend required.

## Purpose

This project exists to be **built live on camera** while Ziggy visualizes the agent team constructing it. The final output opens in a new browser tab showing a fully functional habit tracker.

## Target User

Anyone who wants to build daily habits with visual streak tracking and gentle reminders.

## Core Features

### F1: Habit Management
- Add new habits with name, icon (emoji picker), and target frequency (daily/weekly)
- Edit habit name, icon, and frequency
- Delete habits with confirmation
- Reorder habits via drag-and-drop

### F2: Daily Check-In
- Today's view shows all habits as cards
- Tap/click a card to mark complete (satisfying animation)
- Undo within 5 seconds of marking
- Visual distinction between completed and pending habits

### F3: Streak Tracking
- Calculate current streak (consecutive days completed)
- Show longest streak ever for each habit
- Streak counter on each habit card with fire emoji for active streaks
- Streak freeze: allow 1 missed day without breaking streak (configurable)

### F4: Dashboard / Stats
- Weekly heat map (7-day grid, color intensity = completion rate)
- Monthly calendar view with colored dots per habit
- Overall completion percentage (today, this week, this month)
- "Best day" and "total completions" lifetime stats

### F5: Reminders
- Browser notification permission request (optional)
- Set reminder time per habit (morning/afternoon/evening/custom)
- Notification fires if habit not yet completed by reminder time
- Uses `Notification` API — no service worker required for demo

### F6: Theme
- Dark mode by default (Tokyo Night palette to match Ziggy)
- Light mode toggle
- Smooth transitions between themes

## Non-Functional Requirements

- **Single HTML file** — All CSS and JS inline (matches Ziggy's architecture philosophy)
- **No dependencies** — Vanilla JS, no React/Vue/npm
- **localStorage only** — No backend, no database
- **Mobile responsive** — Works on phone screens
- **60fps animations** — CSS transitions and requestAnimationFrame where needed
- **Accessible** — Keyboard navigable, ARIA labels, sufficient contrast

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Markup | HTML5 semantic elements |
| Styling | CSS3 with custom properties (variables) |
| Logic | Vanilla JavaScript (ES6+) |
| Storage | localStorage (JSON serialization) |
| Notifications | Web Notifications API |
| Icons | Emoji (no icon library needed) |

## File Structure

```
demo/
  index.html          # The complete app (single file)
  PRD.md              # This document
  SPEC.md             # Technical specification
  CLAUDE.md           # Instructions for Claude Code agents
```

## Success Criteria

1. User can add 3+ habits and check them off
2. Streaks calculate correctly across days
3. Dashboard shows meaningful stats after a few days of mock data
4. App loads in <1 second
5. Looks polished enough for a YouTube demo video
6. Total build time by agent team: under 10 minutes
