# Agent Office — Visualization Concept (Phase 2+)

*Captured Feb 16, 2026 — Roy's vision for the visual mode*

## The Key Insight

The Claude Code terminal already shows the complete agent team picture:

```
* Writing compliance test suite... (17m 40s - 546.2k tokens)
  | - Fix 11 broken frontend links by creating missing page.tsx files (@link-fixer)
      Searching for href: '/caregiver/...
    - Write comprehensive security test suite (@security-tester)
      Running Verify session tests...
    - Write comprehensive compliance test suite for Alberta HIA requirements (@compliance-tester)
    - Study existing test patterns and helpers (@coverage-booster)
    - Write Training module tests (9% -> 70%+) (@coverage-booster)
    - Verify all new tests pass (@coverage-booster)
    [ ] Fix 11 broken frontend links
    [ ] Write security test suite
    [x] Write compliance test suite
    ...+4 pending
```

This has **everything**: parent task, agent hierarchy, live activity, task list with status, time + token cost. But it's:
- Trapped in the terminal (can't see from phone or another screen)
- Flat text (requires reading to understand state at a glance)
- Not recordable as a compelling visual for OBS/content
- Lost when you scroll or the session ends
- No history across sessions

**Our dashboard is a web visualization of this exact data.** Same hierarchy, same task list, same live activity — but presented as a rich, glanceable, recordable visual. The hooks capture what the terminal shows, and we render it better.

## Core Reframe

"Office" is a misnomer. Agents aren't workers at desks — they're builders constructing software. The visualization should show **the system being built**, not an abstract office metaphor. It's a visual representation of what Claude Code agents are doing, their collaboration with each other and with the human.

## Design Principles

### 1. The Scene IS the Project

Each project gets its own visualization space. The "environment" is the project structure itself — modules, files, architecture components visible as labeled elements. When agents work on a part of the system, that part lights up / animates.

If Claude Code is running on multiple projects simultaneously, each gets a separate panel/space.

### 2. Claude Bot Agents (Not Abstract Dots)

Use the Claude Code bot icon/image for every agent:
- Same base bot shape
- **Color** differentiates agents (blue researcher, green coder, purple reviewer, etc.)
- **Label** below each bot (agent name/role)
- Recognizable Claude Code identity throughout

### 3. Structure = What's Being Built

The project structure (from PRD, spec, or file tree) is the visual scaffold:
- Components/modules shown as labeled blocks
- Files shown within their module
- Architecture connections visible
- As agents work on parts, those parts change state (dim -> active -> complete)

### 4. Story Arc / Narrative

The visualization tells the story of how Claude built something:
- **Research phase** — Agents exploring, reading, searching (scan/search animations)
- **Architecture phase** — Structure taking shape (blocks appearing)
- **Implementation phase** — Agents actively building (writing, editing)
- **Testing phase** — Verification, green/red results

This creates a recordable narrative for OBS — "watch Claude Code build a feature from spec to working code."

### 5. Per-Project Isolation

- Each active project = separate space
- Session selector switches between project views
- Could show multiple projects side-by-side if screen allows

## Agent Visualization

```
  +---------+
  |  (o o)  |    <- Claude bot face (SVG)
  |   ---   |    <- Tinted by agent color
  +---------+
   Researcher     <- Label
   [Reading]      <- Current activity
```

Color palette (Tokyo Night derived):
- Lead: #7aa2f7 (blue)
- Researcher: #bb9af7 (purple)
- Coder: #9ece6a (green)
- Reviewer: #e0af68 (yellow)
- Tester: #7dcfff (cyan)
- Custom: #ff9e64 (orange)

## Project Structure Visualization

```
+------------------------------------------+
|  PROJECT: agent-office                   |
|  [============60%==========-------]      |
|                                          |
|  +----------+  +----------+  +--------+  |
|  | hook.py  |  | server   |  | HTML   |  |
|  | COMPLETE |  | BUILDING |  | NEXT   |  |
|  +----------+  +----------+  +--------+  |
|       |              |                    |
|  [Bot: Done]    [Bot: Coder]              |
|                 [Bot: Researcher]         |
+------------------------------------------+
```

Components derived from:
- PRD sections (if available)
- Spec file structure (if available)
- Git file tree (fallback)
- Agent task descriptions

## Recording / OBS Use Case

- Clean, visually distinct scene that reads well on video
- Smooth animations (not jarring rapid updates)
- Status progression visible at a glance
- Session timeline at bottom could show elapsed time
- Could add a "cinematic" mode that emphasizes transitions

## Implementation Notes

- Phase 2 starts with Text Mode (already built) + this visual mode
- Claude bot SVG can be a simple inline SVG (no external assets)
- Color tinting via CSS `filter: hue-rotate()` or SVG fill
- Project structure can be parsed from spec.md or file tree
- Animation budget: keep under 300 lines CSS (same constraint)
- Mobile: auto-falls back to Text Mode (this visual needs desktop space)

## Three View Modes

### 1. Text Mode (Phase 1 — DONE)
The information-dense log view. Mobile-friendly. Already built.

### 2. Builder Mode (Phase 2 — NEXT)
Visual representation mirroring the terminal hierarchy:
- Claude bot agents (color-tinted SVG) with labels
- Task tree showing parent -> sub-agent hierarchy (matching terminal indentation)
- Live activity per agent (speech bubbles or activity labels)
- Project structure as the scaffold being built
- Human prompts visible as the "direction" entering the scene

### 3. Cinematic Mode (Phase 3+ — FUTURE)
OBS-optimized recording mode:
- Slower, smoother transitions
- Larger text, higher contrast
- Session timeline scrubber at bottom
- "Replay" capability from JSONL history
- Title card at start (project name, date, goal)

## Human in the Loop

The human (Roy) is part of the story:
- `UserPromptSubmit` events show as human direction entering the scene
- Steering decisions visible ("user redirected team to focus on X")
- The collaboration between human intent and agent execution is the narrative
- Not just "agents doing things" — it's "human + agents building together"

## Open Questions

- How to represent the project structure when no PRD/spec exists? (fallback to file tree?)
- Should agents have "thought bubbles" showing what they're thinking/planning?
- How granular should the structure be? (module level vs file level vs function level)
- Should completed parts of the structure change visual state permanently or fade?
- Should the terminal hierarchy view (indented tree) be a fourth mode, or integrated into Builder Mode?
- How to represent token cost visually? (size of agent? progress bar? counter?)
