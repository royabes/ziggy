# Habit Tracker — Technical Specification

## Architecture

Single HTML file (`index.html`) with inline `<style>` and `<script>` blocks. No external dependencies.

## Data Model

```javascript
// localStorage key: "ziggy-habits-data"
{
  habits: [
    {
      id: "h_" + timestamp,
      name: "Morning Run",
      icon: "🏃",
      frequency: "daily",         // "daily" | "weekly"
      reminderTime: "07:00",      // HH:MM or null
      streakFreezeEnabled: true,
      createdAt: "2026-02-16T00:00:00Z",
      order: 0
    }
  ],
  completions: {
    // key: "habitId:YYYY-MM-DD", value: true
    "h_1708041600000:2026-02-16": true
  },
  settings: {
    theme: "dark",                // "dark" | "light"
    streakFreezeDefault: true
  }
}
```

## Component Breakdown

### 1. App Shell
- Header: "Habit Tracker" title + theme toggle + settings gear
- Navigation: Today | Stats | Settings (tab bar at bottom on mobile, sidebar on desktop)
- Content area with animated view transitions (CSS transform + opacity)

### 2. Today View (default)
- Date header: "Monday, February 16" with left/right arrows to browse days
- Habit cards in a vertical list:
  ```
  ┌────────────────────────────────┐
  │ 🏃  Morning Run          🔥 12 │
  │     ✓ Done today              │
  └────────────────────────────────┘
  ```
- Card states: pending (muted), completed (bright + checkmark), missed (red tint for past days)
- Tap to complete: ripple animation + confetti burst + checkmark morph
- FAB (floating action button) bottom-right: "+" to add new habit

### 3. Add/Edit Habit Modal
- Slide-up modal with backdrop blur
- Fields: Name (text input), Icon (emoji grid picker), Frequency (toggle), Reminder (time picker)
- Save / Cancel / Delete (edit mode only) buttons
- Emoji picker: grid of 30 common habit emojis (fitness, food, sleep, study, etc.)

### 4. Stats Dashboard
- **Weekly Heat Map**: 7 columns (Mon-Sun), rows per habit, cells colored by completion
- **Monthly Calendar**: Grid of 28-31 cells, each with colored dots per completed habit
- **Summary Cards**:
  - Today: X/Y completed (circular progress ring)
  - This Week: percentage bar
  - Current Best Streak: number + habit name
  - Total Completions: lifetime count

### 5. Streak Calculator

```javascript
function calculateStreak(habitId, completions, today) {
  let streak = 0;
  let date = new Date(today);
  // Check today first
  let key = habitId + ":" + formatDate(date);
  if (completions[key]) streak++;
  // Walk backwards
  while (true) {
    date.setDate(date.getDate() - 1);
    key = habitId + ":" + formatDate(date);
    if (completions[key]) {
      streak++;
    } else if (streakFreezeEnabled && !usedFreeze) {
      usedFreeze = true; // allow one gap
      continue;
    } else {
      break;
    }
  }
  return streak;
}
```

### 6. Notification System

```javascript
function scheduleReminders() {
  if (!("Notification" in window)) return;
  if (Notification.permission === "default") {
    Notification.requestPermission();
  }
  // Check every minute
  setInterval(() => {
    const now = new Date();
    const timeStr = pad(now.getHours()) + ":" + pad(now.getMinutes());
    habits.forEach(h => {
      if (h.reminderTime === timeStr && !isCompletedToday(h.id)) {
        new Notification("Habit Reminder", {
          body: h.icon + " Time for: " + h.name,
          tag: h.id // prevents duplicates
        });
      }
    });
  }, 60000);
}
```

## CSS Design System

```css
:root {
  /* Tokyo Night Dark (default) */
  --bg: #1a1b26;
  --surface: #24283b;
  --surface-hi: #2d3154;
  --border: #414868;
  --text: #a9b1d6;
  --text-dim: #565f89;
  --blue: #7aa2f7;
  --green: #9ece6a;
  --yellow: #e0af68;
  --red: #f7768e;
  --purple: #bb9af7;
  --cyan: #7dcfff;

  /* Spacing */
  --gap-xs: 4px;
  --gap-sm: 8px;
  --gap-md: 16px;
  --gap-lg: 24px;
  --gap-xl: 32px;

  /* Radius */
  --radius-sm: 8px;
  --radius-md: 12px;
  --radius-lg: 16px;
  --radius-full: 9999px;
}

[data-theme="light"] {
  --bg: #f0f0f5;
  --surface: #ffffff;
  --surface-hi: #e8e8f0;
  --border: #d0d0e0;
  --text: #1a1b26;
  --text-dim: #6a6a8a;
}
```

## Animation Specs

| Animation | Trigger | Duration | Easing |
|-----------|---------|----------|--------|
| Card complete | Tap habit | 400ms | cubic-bezier(0.34, 1.56, 0.64, 1) |
| Confetti burst | Complete | 800ms | ease-out |
| Streak fire | Streak >= 3 | 1s loop | ease-in-out |
| Modal slide | Open/close | 300ms | cubic-bezier(0.4, 0, 0.2, 1) |
| View transition | Tab switch | 250ms | ease |
| Theme toggle | Click | 200ms | ease |

## Mock Data (Pre-loaded for Demo)

On first load, if no data exists, populate with:

```javascript
const DEMO_HABITS = [
  { name: "Morning Run", icon: "🏃", frequency: "daily", reminderTime: "07:00" },
  { name: "Read 30 min", icon: "📚", frequency: "daily", reminderTime: "21:00" },
  { name: "Meditate", icon: "🧘", frequency: "daily", reminderTime: "06:30" },
  { name: "Drink Water", icon: "💧", frequency: "daily", reminderTime: null },
  { name: "Code Practice", icon: "💻", frequency: "daily", reminderTime: "19:00" },
];
// Pre-fill 14 days of semi-random completions for demo visual appeal
```

## Build Order (for agents)

1. HTML structure + CSS variables + dark theme
2. Data layer (localStorage CRUD, streak calculator)
3. Today view (habit cards, completion toggle, animations)
4. Add/Edit modal (form, emoji picker)
5. Stats dashboard (heat map, calendar, summary cards)
6. Notifications + settings
7. Light theme + responsive breakpoints
8. Mock data seeding + polish

## Testing Checklist

- [ ] Add a new habit
- [ ] Complete a habit (animation plays)
- [ ] Streak increments correctly
- [ ] Delete a habit
- [ ] Stats show data
- [ ] Theme toggle works
- [ ] Mobile layout renders correctly
- [ ] Refresh preserves data (localStorage)
