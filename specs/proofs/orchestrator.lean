import Quint

/-! `specs/orchestrator.qnt` 的三条安全性质对任意多个节点、任意多次启动、任意多次故障都成立。

归纳不变量 `Inv` 分两半：启动表自身的规律（`Table`），以及每个节点与启动表之间的规律（`Agrees`）。
步骤也分两类：只动启动表、而且每次启动只进不退的（`Advances`），和只动一个节点的（`Inv.atNode`）；
计划新的启动与取授权各自单独证明。 -/

quint_module "../orchestrator.qnt" (main := orchestratorProtocol)
  (invariants := [terminatedIsTrue, atMostOneLiveLaunch, exitedIsTrue])

#gen_steps

open Quint

abbrev Launches := Map Int Launch
abbrev launchOf (s : State_) (l : Int) : Launch := Map.get s.launches l
abbrev nodeOf (s : State_) (n : String) : Node := Map.get s.nodes n

abbrev Live (launch : Launch) : Prop :=
  launch.state = "assigned" ∨ launch.state = "running" ∨ launch.state = "stopping"

abbrev Node.cgroup (node : Node) (l : Int) : String := Map.get node.cgroups l

abbrev Alive (node : Node) (l : Int) : Prop := node.cgroup l = "granted" ∨ node.cgroup l = "up"

/-- 进程已经没有了，而且节点手上的应有列表不会让它再启动。 -/
abbrev Gone (node : Node) (l : Int) : Prop :=
  node.cgroup l = "empty" ∨ (node.cgroup l = "absent" ∧ ∀ d ∈ node.desired, l ∉ d.start)

/-- 启动表自身的规律。 -/
structure Table (launches : Launches) (next : Int) : Prop where
  fresh : ∀ l ∈ launches, next ≤ l ↔ (Map.get launches l).state = "none"
  states : ∀ l ∈ launches,
    (Map.get launches l).state = "none" ∨ Live (Map.get launches l) ∨ (Map.get launches l).state = "ended"
  latest : ∀ l ∈ launches, Live (Map.get launches l) → l + 1 = next
  ended : ∀ l ∈ launches, (Map.get launches l).state = "ended" ↔
    ((Map.get launches l).proof = "exited" ∨ (Map.get launches l).proof = "node_lost")
  granted : ∀ l ∈ launches, (Map.get launches l).grant ≠ "" → (Map.get launches l).state ≠ "none"

/-- 节点 `n` 与启动表之间的规律。 -/
structure Agrees (launches : Launches) (waitedFor : Std.ExtTreeSet Int compare) (n : String) (node : Node) :
    Prop where
  domain : ∀ l, l ∈ node.cgroups ↔ l ∈ launches
  home : ∀ l ∈ launches, node.cgroup l ≠ "absent" →
    (Map.get launches l).node = n ∧ (Map.get launches l).state ≠ "none"
  held : ∀ l ∈ launches, Alive node l → (Map.get launches l).grant ≠ ""
  closed : node.opened = false → (∀ r, r ∉ node.report) ∧ (∀ d, d ∉ node.desired)
  gone : ∀ l ∈ launches, l ∈ node.gone → Gone node l ∧ (Map.get launches l).node = n ∧
    (Map.get launches l).state ≠ "none" ∧ (Map.get launches l).state ≠ "assigned"
  reported : ∀ l ∈ launches, ∀ r ∈ node.report, l ∈ r.exited →
    Gone node l ∧ (Map.get launches l).node = n ∧ (Map.get launches l).state ≠ "none" ∧
      (node.cgroup l = "absent" → (Map.get launches l).state ≠ "assigned")
  stray : ∀ l ∈ launches, ∀ r ∈ node.stray, l ∈ r.exited →
    Gone node l ∧ (Map.get launches l).node = n ∧ (Map.get launches l).state ≠ "none" ∧
      (node.opened = true → node.cgroup l = "absent" → (Map.get launches l).state ≠ "assigned")
  exited : ∀ l ∈ launches, (Map.get launches l).proof = "exited" → Gone node l
  toStart : ∀ l ∈ launches, ∀ d ∈ node.desired, l ∈ d.start →
    (Map.get launches l).node = n ∧ (Map.get launches l).state ≠ "none" ∧ l ∉ d.keep ∧ l ∉ d.stop
  toHold : ∀ l ∈ launches, ∀ d ∈ node.desired, l ∈ d.keep ∨ l ∈ d.stop →
    (Map.get launches l).node = n ∧ (Map.get launches l).state ≠ "none" ∧
      (Map.get launches l).state ≠ "assigned"
  unlisted : ∀ l ∈ launches, ∀ d ∈ node.desired,
    l ∉ d.start → l ∉ d.keep → l ∉ d.stop → node.cgroup l ≠ "absent" → (Map.get launches l).state = "ended"
  waited : ∀ g ∈ launches, (Map.get launches g).grant ≠ "" →
    ∀ l ∈ launches, l < g → Alive node l → l ∈ waitedFor

structure Inv (s : State_) : Prop where
  table : Table s.launches s.next
  agrees : ∀ n ∈ s.nodes, Agrees s.launches s.waitedFor n (nodeOf s n)
  honest : s.falselyTerminated = false

theorem Inv.initial {NODES LAUNCHES FLIPS FAULTS} :
    Inv (initialState (NODES := NODES) LAUNCHES FLIPS FAULTS) := by
  refine ⟨?_, fun n hn => ?_, ?_⟩
  · constructor <;> grind [initialState, NO_LAUNCH]
  · constructor <;> grind [initialState, NO_LAUNCH]
  · rfl

/-- 只动启动表、而且每次启动只进不退的步骤。 -/
structure Advances (s t : State_) : Prop where
  nodes : t.nodes = s.nodes
  domain : ∀ l, l ∈ t.launches ↔ l ∈ s.launches
  next : t.next = s.next
  waitedFor : t.waitedFor = s.waitedFor
  honest : t.falselyTerminated = s.falselyTerminated
  node : ∀ l ∈ s.launches, (launchOf t l).node = (launchOf s l).node
  grant : ∀ l ∈ s.launches, (launchOf t l).grant = (launchOf s l).grant
  moves : ∀ l ∈ s.launches, launchOf t l = launchOf s l ∨ Live (launchOf s l) ∧
    (((launchOf t l).state = "running" ∨ (launchOf t l).state = "stopping") ∧
        (launchOf t l).proof = (launchOf s l).proof ∨
      (launchOf t l).state = "ended" ∧ ((launchOf t l).proof = "node_lost" ∨
        (launchOf t l).proof = "exited" ∧ ∀ n ∈ s.nodes, Gone (nodeOf s n) l))

theorem Inv.advance {s t : State_} (inv : Inv s) (h : Advances s t) : Inv t := by
  obtain ⟨hnodes, hdom, hnext, hwait, hhon, hnode, hgrant, hmoves⟩ := h
  obtain ⟨⟨_, _, _, _, _⟩, agrees, _⟩ := inv
  refine ⟨?_, fun n hn => ?_, by grind⟩
  · constructor <;> grind
  · obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := agrees n (hnodes ▸ hn)
    simp only [nodeOf, launchOf, hnodes, hwait] at *
    constructor <;> grind

/-- 只动一个节点的步骤。 -/
theorem Inv.atNode {s t : State_} (inv : Inv s) {n : String} (hn : n ∈ s.nodes) (change : Node → Node)
    (hnodes : t.nodes = Map.setBy s.nodes n change)
    (hlaunches : t.launches = s.launches) (hnext : t.next = s.next) (hwaited : t.waitedFor = s.waitedFor)
    (hhonest : t.falselyTerminated = s.falselyTerminated)
    (h : ∀ node, Table s.launches s.next → Agrees s.launches s.waitedFor n node →
      node = nodeOf s n → Agrees s.launches s.waitedFor n (change node)) : Inv t := by
  refine ⟨by rw [hlaunches, hnext]; exact inv.table, fun m hm => ?_, hhonest ▸ inv.honest⟩
  rw [hlaunches, hwaited]
  by_cases hmn : m = n
  · subst hmn
    simpa [nodeOf, hnodes] using h _ inv.table (inv.agrees m hn) rfl
  · have hm : m ∈ s.nodes := by grind
    have hsame : nodeOf t m = nodeOf s m := by grind
    exact hsame ▸ inv.agrees m hm

set_option hygiene false in
/-- `at_node inv hn [f]`：用 `Inv.atNode`，展开 `f` 就能看出只动了一个节点；留下那个节点要证的。 -/
macro "at_node " inv:term:max hn:term:max "[" fs:ident,* "]" : tactic => `(tactic| (
  apply Inv.atNode $inv $hn
  case hnodes => dsimp only [$[$fs:ident],*]
  case hlaunches => rfl
  case hnext => rfl
  case hwaited => rfl
  case hhonest => rfl
  rintro node ⟨_, _, _, _, _⟩ ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ hnode))

@[grind =] theorem mem_LIVE (x : String) : x ∈ LIVE ↔ x = "assigned" ∨ x = "running" ∨ x = "stopping" := by
  simp [LIVE]

@[grind =] theorem mem_OCCUPIED (x : String) : x ∈ OCCUPIED ↔ x = "starting" ∨ x = "granted" ∨ x = "up" := by
  simp [OCCUPIED]

@[grind =] theorem mem_liveLaunches (s : State_) (l : Int) :
    l ∈ liveLaunches s ↔ l ∈ s.launches ∧ Live (launchOf s l) := by
  simp [liveLaunches, mem_LIVE]

@[grind =] theorem mem_one {α} [Ord α] [Std.TransCmp (compare : α → α → Ordering)]
    [Std.LawfulEqCmp (compare : α → α → Ordering)] (x y : α) : x ∈ Set.ofList [y] ↔ x = y := by
  simp

theorem mem_desiredOf (s : State_) (n : String) (l : Int) :
    (l ∈ (desiredOf s n).start ↔
      l ∈ s.launches ∧ (launchOf s l).node = n ∧ (launchOf s l).state = "assigned") ∧
    (l ∈ (desiredOf s n).keep ↔
      l ∈ s.launches ∧ (launchOf s l).node = n ∧ (launchOf s l).state = "running") ∧
    (l ∈ (desiredOf s n).stop ↔
      l ∈ s.launches ∧ (launchOf s l).node = n ∧ (launchOf s l).state = "stopping") := by
  simp [desiredOf]

theorem apply_cgroup (node : Node) (d : Desired) {l : Int} (h : l ∈ node.cgroups) :
    (apply node d).cgroup l =
      if l ∉ d.start ∧ l ∉ d.keep ∧ l ∉ d.stop then
        (if node.cgroup l = "up" then "empty" else if node.cgroup l = "empty" then "absent" else node.cgroup l)
      else if l ∈ d.start ∧ node.cgroup l = "absent" then "starting"
      else if l ∈ d.stop ∧ node.cgroup l = "up" then "empty"
      else node.cgroup l := by
  simp only [apply, Node.cgroup]
  grind

theorem previousMayRun_iff (s : State_) (l : Int) : previousMayRun s l = true ↔
    ∃ o ∈ s.launches, o < l ∧ (launchOf s o).grant ≠ "" ∧ (launchOf s o).proof = "node_lost" ∧
      ∀ g ∈ s.launches, g < l → (launchOf s g).grant ≠ "" → g ≤ o := by
  simp [previousMayRun]
  grind

theorem isAliveSomewhere_iff (s : State_) (l : Int) :
    isAliveSomewhere s l = true ↔ ∃ n ∈ s.nodes, Alive (nodeOf s n) l := by
  simp [isAliveSomewhere]

theorem Inv.plan {s : State_} (inv : Inv s) (n : String) : Inv (plan s n) := by
  by_cases hk : s.known = false
  · apply inv.advance
    constructor <;> grind [orchestratorProtocol.plan]
  by_cases hp : liveLaunches s = Set.ofList [] ∧ s.next ∈ s.launches ∧ n ∉ s.lost
  · obtain ⟨hl, hn, hlost⟩ := hp
    have dead : ∀ l ∈ s.launches, ¬ Live (launchOf s l) := by
      intro l hl' live
      have : l ∈ liveLaunches s := by grind
      simp [hl] at this
    obtain ⟨⟨_, _, _, _, _⟩, agrees, _⟩ := inv
    refine ⟨?_, fun m hm => ?_, by grind [orchestratorProtocol.plan]⟩
    · constructor <;> grind [orchestratorProtocol.plan, NO_LAUNCH]
    · obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := agrees m (by grind [orchestratorProtocol.plan])
      constructor <;> grind [orchestratorProtocol.plan, NO_LAUNCH]
  · have : orchestratorProtocol.plan s n = s := by grind [orchestratorProtocol.plan]
    rw [this]; exact inv

theorem Inv.accept {s : State_} (inv : Inv s) {n : String} (r : Report)
    (h : ∀ l ∈ s.launches, l ∈ r.exited → Gone (nodeOf s n) l) : Inv (accept s n r) := by
  -- 别的节点从来没有过它。
  have everywhere : ∀ l ∈ s.launches, l ∈ r.exited → (launchOf s l).node = n → ∀ m ∈ s.nodes, Gone (nodeOf s m) l := by
    intro l hl hr hhome m hm
    have := h l hl hr
    have := (inv.agrees m hm).home l hl
    have := (inv.agrees m hm).toStart l hl
    grind
  apply inv.advance
  constructor <;> grind [orchestratorProtocol.accept, end_]

theorem Inv.declareLost {s : State_} (inv : Inv s) (n : String) {t : State_}
    (ht : t = { s with
      faults := s.faults - 1, lost := Set.union s.lost (Set.ofList [n]),
      launches := Map.mapBy (Map.keys s.launches) fun l =>
        if (launchOf s l).node = n ∧ Set.mem (launchOf s l).state LIVE = true then end_ (launchOf s l) "node_lost"
        else launchOf s l }) : Inv t := by
  subst ht
  apply inv.advance
  constructor <;> grind [end_]

theorem Inv.sendReport {s : State_} (inv : Inv s) {n : String} (hn : n ∈ s.nodes) (h : (nodeOf s n).opened = true) :
    Inv (sendReport s n) := by
  at_node inv hn [orchestratorProtocol.sendReport]
  constructor <;> grind [orchestratorProtocol.sendReport, observed]

theorem Inv.answer {s : State_} (inv : Inv s) {n : String} (hn : n ∈ s.nodes) {r : Report}
    (hr : r ∈ (nodeOf s n).report) : Inv (answer s n r) := by
  have opened : (nodeOf s n).opened = true := by grind [(inv.agrees n hn).closed]
  have after := inv.accept r fun l hl h => ((inv.agrees n hn).reported l hl r hr h).1
  at_node after (by simpa [orchestratorProtocol.accept] using hn) [orchestratorProtocol.answer]
  have desired := mem_desiredOf (orchestratorProtocol.accept s n r) n
  have opened : node.opened = true := by grind [orchestratorProtocol.accept]
  generalize orchestratorProtocol.accept s n r = s' at *
  clear inv after hr
  constructor <;> grind

/-- 拿到授权，即将启动。声明“旧实例已终止”之前没有等过的，此刻都不在运行。 -/
theorem Inv.grant {s : State_} (inv : Inv s) {n : String} {l : Int} (hn : n ∈ s.nodes) (hl : l ∈ s.launches)
    (hc : (nodeOf s n).cgroup l = "starting") : Inv (grant s n l) := by
  by_cases hg : (launchOf s l).node = n ∧ ((launchOf s l).state = "assigned" ∨ (launchOf s l).state = "running")
  case neg =>
    have : orchestratorProtocol.grant s n l =
        { s with nodes := Map.setBy s.nodes n fun node => { node with cgroups := Map.put node.cgroups l "empty" } } := by
      grind [orchestratorProtocol.grant]
    rw [this]
    at_node inv hn []
    have hc : node.cgroup l = "starting" := hnode ▸ hc
    clear this hg inv hnode
    constructor <;> grind
  case pos =>
    obtain ⟨⟨_, _, latest, ended, _⟩, agrees, honest⟩ := inv
    -- 别的启动只要还活着，就已被认定失联，而且在它之后没有人等过它，或者早已等过。
    have waitedOrLost : ∀ m ∈ s.nodes, ∀ o ∈ s.launches, o ≠ l → Alive (nodeOf s m) o →
        o < l ∧ (o ∈ s.waitedFor ∨ previousMayRun s l = true) := by
      intro m hm o ho hol alive
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := agrees m hm
      have hlt : o < l := by grind
      have hlost : (launchOf s o).proof = "node_lost" := by grind
      refine ⟨hlt, ?_⟩
      by_cases hmax : ∀ g ∈ s.launches, g < l → (launchOf s g).grant ≠ "" → g ≤ o
      · right
        exact (previousMayRun_iff s l).mpr ⟨o, ho, hlt, by grind, hlost, hmax⟩
      · left; grind
    generalize ht : orchestratorProtocol.grant s n l = t
    have hnext : t.next = s.next := by grind [orchestratorProtocol.grant]
    have hnodes : t.nodes = Map.setBy s.nodes n fun node =>
        { node with cgroups := Map.put node.cgroups l "granted" } := by grind [orchestratorProtocol.grant]
    have hlaunches : ∃ word, word ≠ "" ∧ t.launches = Map.put s.launches l { launchOf s l with grant := word } := by
      refine ⟨if previousMayRun s l = true then "unknown" else "terminated", by grind, ?_⟩
      grind [orchestratorProtocol.grant]
    have hwaited : ∀ o, o ∈ t.waitedFor ↔
        o ∈ s.waitedFor ∨ previousMayRun s l = true ∧ o ∈ s.launches ∧ o < l := by
      grind [orchestratorProtocol.grant]
    have hhonest : t.falselyTerminated = false := by
      have : previousMayRun s l = false → ∀ o ∈ s.launches, o ≠ l → isAliveSomewhere s o = true →
          o ∈ s.waitedFor := by
        intro hrun o ho hol alive
        obtain ⟨m, hm, alive⟩ := (isAliveSomewhere_iff s o).mp alive
        have := (waitedOrLost m hm o ho hol alive).2
        simpa [hrun] using this
      subst ht
      clear waitedOrLost hnext hnodes hlaunches hwaited latest ended agrees
      cases hrun : previousMayRun s l <;> simp [orchestratorProtocol.grant, hg, honest, hrun]
      refine Bool.eq_false_iff.mpr fun h => ?_
      simp at h
      obtain ⟨o, ⟨ho, hol⟩, alive, unwaited⟩ := h
      exact unwaited (this hrun o ho hol alive)
    obtain ⟨word, _, hlaunches⟩ := hlaunches
    clear ht
    refine ⟨?_, fun m hm => ?_, hhonest⟩
    · constructor <;> grind
    · have hm : m ∈ s.nodes := by grind
      have := waitedOrLost m hm
      have hnode : nodeOf t m =
          if m = n then { nodeOf s m with cgroups := Map.put (nodeOf s m).cgroups l "granted" } else nodeOf s m := by
        grind
      rw [hnode, hlaunches]
      clear hnode hnodes waitedOrLost
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := agrees m hm
      have hc : m = n → (nodeOf s m).cgroup l = "starting" := by rintro rfl; exact hc
      generalize nodeOf s m = node at *
      clear agrees
      split <;> dsimp only <;> constructor <;> grind

set_option maxHeartbeats 4000000 in
theorem reachable_inv : ∀ {NODES LAUNCHES FLIPS FAULTS} (th : Theory NODES LAUNCHES FLIPS FAULTS) s,
    (relationalTransitionSystem NODES LAUNCHES FLIPS FAULTS).reachable th s → Inv s.s := by
  refine reachable_induction (fun _ s => Inv s.s) (fun _ _ _ h => ?_) (fun _ s _ _ inv h => ?_)
  · cases h; exact Inv.initial
  cases h
  case Plan => exact inv.plan _
  case SendReport hn h => exact inv.sendReport (by simpa using hn) h
  case Answer hn h => exact inv.answer (by simpa using hn) h
  case Grant hn _ hl h => exact inv.grant (by simpa using hn) (by simpa using hl) h
  case DeclareLost => exact inv.declareLost _ rfl
  case ReadGateway => exact inv.advance (by constructor <;> grind)
  case NeedChanges => exact inv.advance (by constructor <;> grind)
  case AnswerStray n r hn h =>
    have hn : n ∈ s.s.nodes := by simpa using hn
    have after := inv.accept r fun l hl hr => ((inv.agrees n hn).stray l hl r h hr).1
    at_node after (by simpa [accept] using hn) []
    constructor <;> grind
  case ApplyDesired n d hn hd =>
    at_node inv (by simpa using hn) []
    have cgroup := fun l => apply_cgroup node d (l := l)
    have rest : (apply node d).desired = Set.ofList [] ∧ (apply node d).opened = node.opened ∧
        (apply node d).report = node.report ∧ (apply node d).stray = node.stray := ⟨rfl, rfl, rfl, rfl⟩
    have keys : ∀ l, l ∈ (apply node d).cgroups ↔ l ∈ node.cgroups := by simp [apply]
    have gone : ∀ l, l ∈ (apply node d).gone ↔ (l ∈ d.keep ∨ l ∈ d.stop) ∧ node.cgroup l = "absent" := by
      simp [apply]
    have hd : d ∈ node.desired := hnode ▸ hd
    generalize apply node d = after at *
    constructor <;> grind
  all_goals
    at_node inv (by simpa using ‹_ ∈ Map.keys s.s.nodes›) []
    constructor <;> grind [forgetful]

theorem terminatedIsTrue_holds : holds% terminatedIsTrue := by
  intro _ _ _ _ th s h
  have inv := (reachable_inv th s h).honest
  simp [terminatedIsTrue]
  exact inv

theorem atMostOneLiveLaunch_holds : holds% atMostOneLiveLaunch := by
  intro _ _ _ _ th s h
  have inv := (reachable_inv th s h).table.latest
  have : Set.size (liveLaunches s.s) ≤ Set.size (Set.ofList [s.s.next - 1]) :=
    Set.size_le_of_subseteq fun l hl => by grind
  rw [Set.size_ofList (by simp)] at this
  simp [atMostOneLiveLaunch]
  exact this

theorem exitedIsTrue_holds : holds% exitedIsTrue := by
  intro _ _ _ _ th s h
  have inv := (reachable_inv th s h).agrees
  have : ∀ l ∈ s.s.launches, (launchOf s.s l).proof = "exited" → isAliveSomewhere s.s l = false := by
    intro l hl hp
    have := fun n hn => (inv n hn).exited l hl hp
    have := isAliveSomewhere_iff s.s l
    clear h
    grind
  simp [exitedIsTrue]
  exact this
