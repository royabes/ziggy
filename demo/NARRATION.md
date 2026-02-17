# Ziggy — YouTube Demo Video Script

**Title**: "I Built a Dashboard to Watch AI Agents Build Software — Live"
**Length**: 4-6 minutes
**Style**: Casual dev showcase, screen recording with voiceover

---

## INTRO (0:00 - 0:30)

**[Screen: Terminal with Claude Code running]**

> "When you ask Claude Code to build something, it spawns a team of AI agents. An architect designs the system, coders write the files, testers verify everything. But all you see... is text scrolling by in a terminal."

**[Screen: Ziggy dashboard appears — empty, waiting]**

> "So I built Ziggy. It hooks into Claude Code and turns every tool call, every file write, every agent spawn into a live isometric visualization. Think of it as a window into the AI's construction site."

---

## THE DASHBOARD (0:30 - 1:30)

**[Screen: Ziggy builder mode, zoomed in on empty platform]**

> "This is the build site. That sandy platform is where everything happens. The main Claude agent — the gold one with the star — is the orchestrator. It stays at the center, directing the work."

**[Screen: Point out UI elements]**

> "On the left, you've got the mission — what you asked Claude to build. The team roster shows each agent and their status. On the right, a live event log of every action."

**[Screen: Rotate the view with toolbar buttons and right-drag]**

> "You can rotate the world, zoom in and out, switch to a top-down view. Everything updates in real time over WebSocket."

---

## THE LIVE BUILD (1:30 - 4:00)

**[Screen: Terminal — type the prompt]**

> "Let's build something. I'm going to ask Claude to build a habit tracker app — a single-page web app with streak tracking, daily check-ins, and a stats dashboard."

**[Screen: Split view — terminal left, Ziggy right]**

> "Watch. As soon as I hit enter, the main agent starts planning. It reads the PRD, the spec..."

**[Screen: Agents spawn in Ziggy]**

> "And now it's spawning subagents. See them pop in? Each one is a smaller character. The architect gets a crown, the coder gets glasses, the tester gets a hard hat."

**[Screen: Blocks appearing in the pyramid]**

> "Every file they create becomes a block in the pyramid. CSS files at the base, JavaScript logic in the middle, tests near the top. The pyramid grows from the ground up — just like building a real ziggurat."

**[Screen: Agents walking to blocks, speech bubbles]**

> "When an agent picks up a file, you can see it walking to the supply pile, grabbing a block, carrying it to the build site. Those speech bubbles show what tool they're using — Write, Edit, Bash, Read."

**[Screen: Test failure — red flash]**

> "Oh — test failure. See the red flash and the smoke? The tester found a bug. Now watch the coder fix it..."

**[Screen: Tests pass, celebration]**

> "Tests pass. Green burst. And when all tasks complete..."

**[Screen: BUILD COMPLETE fireworks]**

> "Fireworks. Three waves of them. With sound effects."

---

## THE RESULT (4:00 - 4:45)

**[Screen: Open new tab showing the habit tracker app]**

> "And here's what they built. A fully functional habit tracker. Dark mode with Tokyo Night colors. You can add habits, check them off — see that satisfying animation? Streak tracking, a stats dashboard with a heat map..."

**[Screen: Click through the app features]**

> "All of this was built by AI agents in under 10 minutes. And I got to watch every step of it happen in real time."

---

## HOW IT WORKS (4:45 - 5:30)

**[Screen: Diagram or code showing the architecture]**

> "The architecture is dead simple. Three files. A hook script that runs on every Claude Code tool call and POSTs an event. A Python server that maintains state and pushes updates over WebSocket. And the browser renders it all — isometric canvas, procedural sound effects, the whole thing inline in a single Python file."

**[Screen: Show the install process]**

> "Install is one command. It sets up hooks, starts a background service, and you're watching. Zero overhead when disabled — the hook checks a file and exits in under a millisecond."

---

## OUTRO (5:30 - 6:00)

**[Screen: Ziggy dashboard with completed pyramid]**

> "Ziggy is open source. Link in the description. If you use Claude Code and want to see what your agents are actually doing, give it a try."

**[Screen: GitHub page]**

> "Star the repo if you find it useful. And if you build something cool with it, I'd love to see it."

**[End card with GitHub link: github.com/royabes/ziggy]**

---

## Production Notes

### Recording Setup
- **Primary**: OBS Studio recording browser + terminal
- **Resolution**: 2560x1440 (1440p) — scales well to 4K YouTube player
- **FPS**: 60fps (critical for smooth canvas animations)
- **Audio**: Record narration separately in Audacity, mix in post

### Shot List
1. Terminal with Claude Code (5 sec)
2. Ziggy empty state (3 sec)
3. Ziggy builder mode walkthrough (30 sec)
4. Prompt entry in terminal (5 sec)
5. Split screen: terminal + Ziggy (120 sec — the main build sequence)
6. Celebration/fireworks (10 sec)
7. Habit tracker app demo (30 sec)
8. Architecture diagram (15 sec)
9. Install command (10 sec)
10. GitHub page outro (10 sec)

### Thumbnail
- Ziggy isometric view with agents + pyramid at 45 degrees
- Bold text: "AI Agents Building Software"
- Bright green/cyan accents on dark background
