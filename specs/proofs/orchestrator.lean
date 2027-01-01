import Quint

/-! `specs/orchestrator.qnt` 的三条安全性质对任意多个节点、任意多次启动、任意多次故障都成立。

归纳不变量 `Inv` 分两半：启动表自身的规律（`Table`），以及每个节点与启动表之间的规律（`Agrees`）。
步骤也分两类：只动启动表、而且每次启动只进不退的（`Advances`），和只动一个节点的（`Inv.atNode`）；
计划新的启动与取授权各自单独证明。 -/

quint_module "../orchestrator.qnt" (main := orchestratorProtocol)
  (invariants := [terminatedIsTrue, atMostOneLiveLaunch, exitedIsTrue, settlesAsNeeded])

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

/-- 补充用于 `settlesAsNeeded` 的简单结构不变量：节点集非空、启动编号域连续、活跃启动必落在已知节点、cgroup 域及取值完备。 -/
structure Extra (s : State_) : Prop where
  nonempty_nodes : ∃ n, n ∈ s.nodes
  next_pos : 1 ≤ s.next
  contig : ∀ l ∈ s.launches, ∀ k : Int, 1 ≤ k → k ≤ l → k ∈ s.launches
  live_home : ∀ l ∈ s.launches, Live (launchOf s l) → (launchOf s l).node ∈ s.nodes
  dom : ∀ n ∈ s.nodes, ∀ l, l ∈ (nodeOf s n).cgroups ↔ l ∈ s.launches
  cgroup_kind : ∀ n ∈ s.nodes, ∀ l ∈ s.launches,
    (nodeOf s n).cgroup l = "absent" ∨ (nodeOf s n).cgroup l = "starting" ∨
    (nodeOf s n).cgroup l = "granted" ∨ (nodeOf s n).cgroup l = "up" ∨ (nodeOf s n).cgroup l = "empty"

theorem Extra.initial {NODES LAUNCHES FLIPS FAULTS} (hne : NODES ≠ Set.ofList []) :
    Extra (initialState (NODES := NODES) LAUNCHES FLIPS FAULTS) := by
  have hex : ∃ n, n ∈ NODES := by
    by_contra hall
    apply hne
    apply Std.ExtTreeSet.ext_get?
    intro k
    have hk : k ∉ NODES := fun hk => hall ⟨k, hk⟩
    have h1 : NODES.get? k = none := by
      cases hg : NODES.get? k with
      | none => rfl
      | some _ => exact absurd (Std.ExtTreeSet.mem_iff_isSome_get?.mpr (by simp [hg])) hk
    rw [h1]; symm
    cases hg : (Set.ofList ([] : _root_.List String)).get? k with
    | none => rfl
    | some _ =>
      have : k ∈ Set.ofList ([] : _root_.List String) := Std.ExtTreeSet.mem_iff_isSome_get?.mpr (by simp [hg])
      simp at this
  refine ⟨?_, by simp [initialState], ?_, ?_, ?_, ?_⟩
  · obtain ⟨n, hn⟩ := hex; exact ⟨n, by simp [initialState, hn]⟩
  · intro l hl k hk1 hkl
    simp only [initialState, Map.mem_mapBy, Set.mem_to] at hl ⊢
    omega
  · intro l hl hlive; grind [initialState, NO_LAUNCH]
  · intro n hn l; grind [initialState]
  · intro n hn l hl; left; grind [initialState]

theorem Extra.plan_pres {s : State_} (ex : Extra s) (n : String) (hn : n ∈ s.nodes) : Extra (plan s n) := by
  obtain ⟨hnn, hnp, hcon, hlh, hdom, hcg⟩ := ex
  unfold orchestratorProtocol.plan
  dsimp only
  split
  · refine ⟨hnn, hnp, ?_, ?_, ?_, ?_⟩
    · intro l hl k hk1 hkl; grind
    · intro l hl hlive; grind
    · intro m hm l; have := hdom m hm l; grind
    · intro m hm l hl; exact hcg m hm l (by grind)
  · split
    · refine ⟨hnn, by dsimp only; omega, ?_, ?_, ?_, ?_⟩
      · intro l hl k hk1 hkl; grind
      · intro l hl hlive
        by_cases hle : l = s.next
        · subst hle; grind
        · have hl' : l ∈ s.launches := by grind
          have := hlh l hl' (by grind)
          grind
      · intro m hm l; have := hdom m hm l; grind
      · intro m hm l hl; exact hcg m hm l (by grind)
    · exact ⟨hnn, hnp, hcon, hlh, hdom, hcg⟩

theorem Extra.accept_pres {s : State_} (ex : Extra s) (n : String) (r : Report) : Extra (accept s n r) := by
  obtain ⟨hnn, hnp, hcon, hlh, hdom, hcg⟩ := ex
  refine ⟨hnn, hnp, ?_, ?_, ?_, ?_⟩
  · intro l hl k hk1 hkl; grind [orchestratorProtocol.accept]
  · intro l hl hlive; grind [orchestratorProtocol.accept, end_]
  · intro m hm l; have := hdom m hm l; grind [orchestratorProtocol.accept]
  · intro m hm l hl; exact hcg m hm l (by grind [orchestratorProtocol.accept])

set_option maxHeartbeats 4000000 in
theorem reachable_extra : ∀ {NODES LAUNCHES FLIPS FAULTS} (th : Theory NODES LAUNCHES FLIPS FAULTS) s,
    (relationalTransitionSystem NODES LAUNCHES FLIPS FAULTS).reachable th s → Extra s.s := by
  refine reachable_induction (fun _ s => Extra s.s) (fun _ _ _ h => ?_) (fun _ s _ _ ex h => ?_)
  · cases h with
    | init hne => exact Extra.initial hne
  cases h
  case Plan n hn => exact ex.plan_pres n (by simpa using hn)
  case Answer n r hn _ =>
    have ex' := ex.accept_pres n r
    obtain ⟨hnn, hnp, hcon, hlh, hdom, hcg⟩ := ex'
    have hn' : n ∈ (accept s.s n r).nodes := by grind [accept]
    refine ⟨?_, hnp, hcon, ?_, ?_, ?_⟩
    · obtain ⟨m, hm⟩ := hnn; exact ⟨m, by simp [orchestratorProtocol.answer, hm]⟩
    · intro l hl hlive; have := hlh l hl hlive; simp [orchestratorProtocol.answer, this]
    · intro m hm l
      have hm' : m ∈ (accept s.s n r).nodes := by simp [orchestratorProtocol.answer] at hm; grind
      have h1 := hdom m hm' l
      by_cases hmn : m = n
      · subst hmn; simpa [orchestratorProtocol.answer, nodeOf, Map.get_setBy_self] using h1
      · simpa [orchestratorProtocol.answer, nodeOf, Map.get_setBy_of_ne _ (Ne.symm hmn)] using h1
    · intro m hm l hl
      have hm' : m ∈ (accept s.s n r).nodes := by simp [orchestratorProtocol.answer] at hm; grind
      have h1 := hcg m hm' l hl
      by_cases hmn : m = n
      · subst hmn; simpa [orchestratorProtocol.answer, nodeOf, Node.cgroup, Map.get_setBy_self] using h1
      · simpa [orchestratorProtocol.answer, nodeOf, Node.cgroup, Map.get_setBy_of_ne _ (Ne.symm hmn)] using h1
  case AnswerStray n r hn _ =>
    have ex' := ex.accept_pres n r
    obtain ⟨hnn, hnp, hcon, hlh, hdom, hcg⟩ := ex'
    have hn' : n ∈ (accept s.s n r).nodes := by grind [accept]
    refine ⟨?_, hnp, hcon, ?_, ?_, ?_⟩
    · obtain ⟨m, hm⟩ := hnn; exact ⟨m, by simp [hm]⟩
    · intro l hl hlive; have := hlh l hl hlive; simp [this]
    · intro m hm l
      have hm' : m ∈ (accept s.s n r).nodes := by grind
      have h1 := hdom m hm' l
      by_cases hmn : m = n
      · subst hmn; simpa [nodeOf, Map.get_setBy_self] using h1
      · simpa [nodeOf, Map.get_setBy_of_ne _ (Ne.symm hmn)] using h1
    · intro m hm l hl
      have hm' : m ∈ (accept s.s n r).nodes := by grind
      have h1 := hcg m hm' l hl
      by_cases hmn : m = n
      · subst hmn; simpa [nodeOf, Node.cgroup, Map.get_setBy_self] using h1
      · simpa [nodeOf, Node.cgroup, Map.get_setBy_of_ne _ (Ne.symm hmn)] using h1
  case ApplyDesired n d hn _ =>
    obtain ⟨hnn, hnp, hcon, hlh, hdom, hcg⟩ := ex
    refine ⟨?_, hnp, hcon, ?_, ?_, ?_⟩
    · obtain ⟨m, hm⟩ := hnn; exact ⟨m, by grind⟩
    · intro l hl hlive; have := hlh l hl hlive; grind
    · intro m hm l; have := hdom m (by grind) l; grind [apply]
    · intro m hm l hl
      by_cases hmn : m = n
      · subst hmn
        have hm' : m ∈ s.s.nodes := by simpa using hn
        have hlc : l ∈ (nodeOf s.s m).cgroups := (hdom m hm' l).mpr hl
        have hkind := hcg m hm' l hl
        have hupd := apply_cgroup (nodeOf s.s m) d hlc
        have hnode_eq : (nodeOf { s.s with nodes := Map.setBy s.s.nodes m fun node => apply node d } m).cgroup l =
            (apply (nodeOf s.s m) d).cgroup l := by
          simp [nodeOf, Node.cgroup, Map.get_setBy_self]
        rw [hnode_eq, hupd]
        grind
      · have := hcg m (by grind) l hl; grind
  case Grant n hn l hl _ =>
    obtain ⟨hnn, hnp, hcon, hlh, hdom, hcg⟩ := ex
    have hn' : n ∈ s.s.nodes := by simpa using hn
    have hl' : l ∈ s.s.launches := by simpa using hl
    unfold orchestratorProtocol.grant
    dsimp only
    let granted := decide ((Map.get s.s.launches l).node = n) &&
      Set.mem (Map.get s.s.launches l).state (Set.ofList ["assigned", "running"])
    have hnodes_dom : ∀ m, m ∈ Map.setBy s.s.nodes n
        (fun node => { node with cgroups := Map.put node.cgroups l (if granted = true then "granted" else "empty") }) ↔
        m ∈ s.s.nodes := by
      intro m; simp only [Map.mem_setBy]; grind
    have hcg_dom : ∀ m ∈ s.s.nodes, ∀ l',
        l' ∈ (Map.get (Map.setBy s.s.nodes n
          (fun node => { node with cgroups := Map.put node.cgroups l (if granted = true then "granted" else "empty") })) m).cgroups ↔
        l' ∈ s.s.launches := by
      intro m hm l'
      have h1 := hdom m hm l'
      by_cases hmn : m = n
      · subst hmn; simp only [Map.get_setBy_self, Map.mem_put]; grind
      · simp only [Map.get_setBy_of_ne _ (Ne.symm hmn)]; exact h1
    have hcg_kind : ∀ m ∈ s.s.nodes, ∀ l' ∈ s.s.launches,
        let cg := Map.get (Map.get (Map.setBy s.s.nodes n
          (fun node => { node with cgroups := Map.put node.cgroups l (if granted = true then "granted" else "empty") })) m).cgroups l'
        cg = "absent" ∨ cg = "starting" ∨ cg = "granted" ∨ cg = "up" ∨ cg = "empty" := by
      intro m hm l' hlm
      by_cases hmn : m = n
      · subst hmn
        by_cases hll : l' = l
        · subst hll
          simp only [Map.get_setBy_self, Map.get_put_self]
          by_cases hg : granted = true <;> simp [hg]
        · have h1 := hcg m hm l' hlm
          simpa [nodeOf, Node.cgroup, Map.get_setBy_self, Map.get_put_of_ne _ (Ne.symm hll)] using h1
      · have h1 := hcg m hm l' hlm
        simpa [nodeOf, Node.cgroup, Map.get_setBy_of_ne _ (Ne.symm hmn)] using h1
    split
    · refine ⟨?_, hnp, hcon, ?_, ?_, ?_⟩
      · obtain ⟨m, hm⟩ := hnn; exact ⟨m, (hnodes_dom m).mpr hm⟩
      · intro l' hlm hlive; exact (hnodes_dom _).mpr (hlh l' hlm hlive)
      · intro m hm l'; exact hcg_dom m ((hnodes_dom m).mp hm) l'
      · intro m hm l' hlm; exact hcg_kind m ((hnodes_dom m).mp hm) l' hlm
    · have hl_dom : ∀ l', l' ∈ Map.put s.s.launches l
          { Map.get s.s.launches l with grant := if previousMayRun s.s l = true then "unknown" else "terminated" } ↔
          l' ∈ s.s.launches := by
        intro l'; simp only [Map.mem_put]; grind
      have hstate_eq : ∀ l',
          (Map.get (Map.put s.s.launches l
            { Map.get s.s.launches l with grant := if previousMayRun s.s l = true then "unknown" else "terminated" }) l').state =
          (launchOf s.s l').state := by
        intro l'
        by_cases hll : l' = l
        · subst hll; simp [launchOf]
        · simp [launchOf, Map.get_put_of_ne _ (Ne.symm hll)]
      have hnode_eq : ∀ l',
          (Map.get (Map.put s.s.launches l
            { Map.get s.s.launches l with grant := if previousMayRun s.s l = true then "unknown" else "terminated" }) l').node =
          (launchOf s.s l').node := by
        intro l'
        by_cases hll : l' = l
        · subst hll; simp [launchOf]
        · simp [launchOf, Map.get_put_of_ne _ (Ne.symm hll)]
      refine ⟨?_, hnp, ?_, ?_, ?_, ?_⟩
      · obtain ⟨m, hm⟩ := hnn; exact ⟨m, (hnodes_dom m).mpr hm⟩
      · intro l' hlm k hk1 hkl; exact (hl_dom k).mpr (hcon l' ((hl_dom l').mp hlm) k hk1 hkl)
      · intro l' hlm hlive
        have hlm' := (hl_dom l').mp hlm
        have hlive' : Live (launchOf s.s l') := by
          simp only [Live, launchOf] at hlive ⊢; rwa [hstate_eq l'] at hlive
        simp only [launchOf]
        rw [hnode_eq l']
        exact (hnodes_dom _).mpr (hlh l' hlm' hlive')
      · intro m hm l'; exact (hcg_dom m ((hnodes_dom m).mp hm) l').trans (hl_dom l').symm
      · intro m hm l' hlm; exact hcg_kind m ((hnodes_dom m).mp hm) l' ((hl_dom l').mp hlm)
  case DeclareLost =>
    obtain ⟨hnn, hnp, hcon, hlh, hdom, hcg⟩ := ex
    refine ⟨hnn, hnp, ?_, ?_, ?_, ?_⟩
    · intro l hl k hk1 hkl; grind [end_]
    · intro l hl hlive; grind [end_]
    · intro m hm l; have := hdom m hm l; grind [end_]
    · intro m hm l hl; exact hcg m hm l (by grind [end_])
  all_goals
    obtain ⟨hnn, hnp, hcon, hlh, hdom, hcg⟩ := ex
    refine ⟨?_, hnp, hcon, ?_, ?_, ?_⟩
    · obtain ⟨m, hm⟩ := hnn; exact ⟨m, by grind [forgetful, sendReport]⟩
    · intro l hl hlive; have := hlh l hl hlive; clear hcg hdom hlh hcon; grind [forgetful, sendReport]
    · intro m hm l; have := hdom m (by grind [forgetful, sendReport]) l; clear hcg hdom hlh hcon; grind [forgetful, sendReport]
    · intro m hm l hl
      have hm' : m ∈ s.s.nodes := by grind [forgetful, sendReport]
      have h1 := hcg m hm' l hl
      have h2 := hdom m hm' l
      clear hcg hdom hlh hcon
      grind [forgetful, sendReport]

set_option maxHeartbeats 4000000 in
theorem settlesAsNeeded_holds : holds% settlesAsNeeded := by
  intro NODES LAUNCHES FLIPS FAULTS th s h
  have inv := reachable_inv th s h
  have ex := reachable_extra th s h
  have hgoal : s.s.known = s.s.needed →
      (∀ n ∈ s.s.nodes,
        plan s.s n = s.s ∧
        (synced s.s n).launches = s.s.launches ∧
        (nodeOf (synced s.s n) n).cgroups = (nodeOf s.s n).cgroups ∧
        (nodeOf (synced s.s n) n).gone = (nodeOf s.s n).gone ∧
        (nodeOf s.s n).opened = true ∧
        ∀ l ∈ (nodeOf s.s n).cgroups,
          (nodeOf s.s n).cgroup l ≠ "starting" ∧ (nodeOf s.s n).cgroup l ≠ "granted") →
      s.s.lost = Set.ofList [] →
      (∃ l ∈ s.s.launches, (launchOf s.s l).state = "none") →
      Set.size (Set.filter (Map.keys s.s.launches) fun l => isAliveSomewhere s.s l) =
        if s.s.needed = true then 1 else 0 := by
    intro hkn hnodes hlost hfree
    -- 辅助引理 1：对于稳定态中任意节点 n，synced 中的 accept 不改变 launches，apply 不改变 cgroups 和 gone。
    have hsync_step : ∀ n ∈ s.s.nodes,
        accept s.s n (observed (nodeOf s.s n)) = { s.s with lost := Set.exclude s.s.lost (Set.ofList [n]) } ∧
        (apply (nodeOf s.s n) (desiredOf s.s n)).cgroups = (nodeOf s.s n).cgroups ∧
        (apply (nodeOf s.s n) (desiredOf s.s n)).gone = (nodeOf s.s n).gone := by
      intro n hn
      obtain ⟨_, hsl, hsc, hsg, _, _⟩ := hnodes n hn
      have hacc_l : (accept (sendReport s.s n) n (observed (nodeOf s.s n))).launches = s.s.launches := by
        simpa [synced, answer] using hsl
      have hacc_s : (accept s.s n (observed (nodeOf s.s n))).launches = s.s.launches := by
        simpa [sendReport, accept] using hacc_l
      have hdes : desiredOf (answer (sendReport s.s n) n (observed (nodeOf s.s n))) n = desiredOf s.s n := by
        simp [desiredOf, answer, hacc_l]
      have hcg_eq : (apply (nodeOf s.s n) (desiredOf s.s n)).cgroups = (nodeOf s.s n).cgroups := by
        have h1 : (apply (nodeOf (answer (sendReport s.s n) n (observed (nodeOf s.s n))) n)
            (desiredOf (answer (sendReport s.s n) n (observed (nodeOf s.s n))) n)).cgroups = (nodeOf s.s n).cgroups := by
          simpa [synced, nodeOf, Map.get_setBy_self] using hsc
        rw [hdes] at h1
        simpa [apply, answer, sendReport, accept, nodeOf, Map.get_setBy_self] using h1
      have hgn_eq : (apply (nodeOf s.s n) (desiredOf s.s n)).gone = (nodeOf s.s n).gone := by
        have h1 : (apply (nodeOf (answer (sendReport s.s n) n (observed (nodeOf s.s n))) n)
            (desiredOf (answer (sendReport s.s n) n (observed (nodeOf s.s n))) n)).gone = (nodeOf s.s n).gone := by
          simpa [synced, nodeOf, Map.get_setBy_self] using hsg
        rw [hdes] at h1
        simpa [apply, answer, sendReport, accept, nodeOf, Map.get_setBy_self] using h1
      refine ⟨?_, hcg_eq, hgn_eq⟩
      simp [accept] at hacc_s ⊢
      exact hacc_s
    -- 辅助引理 2：稳定态中，cgroup = "up" 必然对应 Live 的 assigned/running 启动（归该节点）。
    have hup_live : ∀ n ∈ s.s.nodes, ∀ l ∈ s.s.launches, (nodeOf s.s n).cgroup l = "up" →
        (launchOf s.s l).node = n ∧ ((launchOf s.s l).state = "assigned" ∨ (launchOf s.s l).state = "running") := by
      intro n hn l hl hup
      have hlc : l ∈ (nodeOf s.s n).cgroups := (ex.dom n hn l).mpr hl
      have hcg_eq := (hsync_step n hn).2.1
      have hget : (apply (nodeOf s.s n) (desiredOf s.s n)).cgroup l = "up" := by
        simp only [Node.cgroup, hcg_eq]; exact hup
      rw [apply_cgroup (nodeOf s.s n) (desiredOf s.s n) hlc] at hget
      have hdes := mem_desiredOf s.s n l
      grind
    -- 辅助引理 3：稳定态中，任意节点和启动，isAliveSomewhere 等价于存在节点使其 cgroup = "up"。
    have halive_up : ∀ l ∈ s.s.launches, isAliveSomewhere s.s l = true ↔
        ∃ n ∈ s.s.nodes, (nodeOf s.s n).cgroup l = "up" := by
      intro l hl
      rw [isAliveSomewhere_iff]
      constructor
      · rintro ⟨n, hn, hg | hu⟩
        · have hng := ((hnodes n hn).2.2.2.2.2 l ((ex.dom n hn l).mpr hl)).2
          exact absurd hg hng
        · exact ⟨n, hn, hu⟩
      · rintro ⟨n, hn, hu⟩
        exact ⟨n, hn, Or.inr hu⟩
    -- 辅助引理 4：任何 Live 启动在稳定态下必然位于其归属节点且 cgroup = "up"，且不可能是 stopping。
    have hlive_up : ∀ l ∈ s.s.launches, Live (launchOf s.s l) →
        (launchOf s.s l).state ≠ "stopping" ∧
        ∃ n ∈ s.s.nodes, (launchOf s.s l).node = n ∧ (nodeOf s.s n).cgroup l = "up" := by
      intro l hl hlive
      let n := (launchOf s.s l).node
      have hn : n ∈ s.s.nodes := ex.live_home l hl hlive
      have hlc : l ∈ (nodeOf s.s n).cgroups := (ex.dom n hn l).mpr hl
      obtain ⟨hacc_eq, hcg_eq, hgn_eq⟩ := hsync_step n hn
      have hno_sg := (hnodes n hn).2.2.2.2.2 l hlc
      have hkind := ex.cgroup_kind n hn l hl
      have hacc_l : (accept s.s n (observed (nodeOf s.s n))).launches = s.s.launches := by
        rw [hacc_eq]
      have hnot_exited : l ∉ (observed (nodeOf s.s n)).exited := by
        intro hex
        have hlkey : l ∈ Map.keys s.s.launches := by simpa using hl
        have hstep : Map.get (accept s.s n (observed (nodeOf s.s n))).launches l = launchOf s.s l := by
          simp [launchOf, hacc_l]
        have hlive_b : Set.mem (Map.get s.s.launches l).state LIVE = true := by grind
        have hex_b : Set.mem l (observed (nodeOf s.s (launchOf s.s l).node)).exited = true := by simpa [n] using hex
        simp only [accept, Map.get_mapBy _ hlkey, n, ne_eq, not_true_eq_false, decide_false,
          Bool.false_eq_true, ite_false] at hstep
        rw [hex_b, hlive_b] at hstep
        simp only [Bool.and_self, ite_true, end_] at hstep
        have : "ended" = (launchOf s.s l).state := congrArg Launch.state hstep
        grind
      have hnot_empty : (nodeOf s.s n).cgroup l ≠ "empty" := by
        intro hemp
        apply hnot_exited
        simp [observed, hlc, hemp]
      have hnot_gone : l ∉ (nodeOf s.s n).gone := by
        intro hgn
        apply hnot_exited
        simp [observed, hgn]
      have hdes := mem_desiredOf s.s n l
      have hget : (apply (nodeOf s.s n) (desiredOf s.s n)).cgroup l = (nodeOf s.s n).cgroup l := by
        simp only [Node.cgroup, hcg_eq]
      rw [apply_cgroup (nodeOf s.s n) (desiredOf s.s n) hlc] at hget
      rcases hkind with habs | hst | hgr | hup | hemp
      · -- cgroup = "absent"
        rcases hlive with hass | hrun | hstop
        · -- assigned: apply would turn "absent" into "starting"
          have : l ∈ (desiredOf s.s n).start := hdes.1.mpr ⟨hl, rfl, hass⟩
          grind
        · -- running: apply would add l to gone
          have hin : l ∈ (apply (nodeOf s.s n) (desiredOf s.s n)).gone := by
            simp [apply, hdes.2.1.mpr ⟨hl, rfl, hrun⟩, habs]
          rw [hgn_eq] at hin
          exact absurd hin hnot_gone
        · -- stopping: apply would add l to gone
          have hin : l ∈ (apply (nodeOf s.s n) (desiredOf s.s n)).gone := by
            simp [apply, hdes.2.2.mpr ⟨hl, rfl, hstop⟩, habs]
          rw [hgn_eq] at hin
          exact absurd hin hnot_gone
      · exact absurd hst hno_sg.1
      · exact absurd hgr hno_sg.2
      · -- cgroup = "up": cannot be stopping because apply turns "up" into "empty"
        have hnst : (launchOf s.s l).state ≠ "stopping" := by
          intro hstop
          have : l ∈ (desiredOf s.s n).stop := hdes.2.2.mpr ⟨hl, rfl, hstop⟩
          grind
        exact ⟨hnst, n, hn, rfl, hup⟩
      · exact absurd hemp hnot_empty
    -- 分情况：needed = true 还是 needed = false
    by_cases hneed : s.s.needed = true
    · simp only [hneed, ite_true]
      obtain ⟨n0, hn0⟩ := ex.nonempty_nodes
      obtain ⟨lfree, hlfree, hnone⟩ := hfree
      have hnext_le : s.s.next ≤ lfree := (inv.table.fresh lfree hlfree).mpr hnone
      have hnext_mem : s.s.next ∈ s.s.launches := ex.contig lfree hlfree s.s.next ex.next_pos hnext_le
      have hlive_ne : liveLaunches s.s ≠ Set.ofList [] := by
        intro hemp
        have hpl := (hnodes n0 hn0).1
        have hnotlost : n0 ∉ s.s.lost := by rw [hlost]; simp
        have hstep : (plan s.s n0).next = s.s.next := congrArg State_.next hpl
        simp [plan, hkn, hneed, hemp, hnext_mem, hnotlost] at hstep
        omega
      have hex_live : ∃ l ∈ s.s.launches, Live (launchOf s.s l) := by
        by_contra hall
        apply hlive_ne
        apply Std.ExtTreeSet.ext_get?
        intro k
        have hk : k ∉ liveLaunches s.s := fun hk => by
          have ⟨h1, h2⟩ := (mem_liveLaunches s.s k).mp hk
          exact hall ⟨k, h1, h2⟩
        have h1 : (liveLaunches s.s).get? k = none := by
          cases hg : (liveLaunches s.s).get? k with
          | none => rfl
          | some _ => exact absurd (Std.ExtTreeSet.mem_iff_isSome_get?.mpr (by simp [hg])) hk
        rw [h1]; symm
        cases hg : (Set.ofList ([] : _root_.List Int)).get? k with
        | none => rfl
        | some _ =>
          have : k ∈ Set.ofList ([] : _root_.List Int) := Std.ExtTreeSet.mem_iff_isSome_get?.mpr (by simp [hg])
          simp at this
      obtain ⟨l0, hl0, hlive0⟩ := hex_live
      obtain ⟨_, nstar, hnstar, _, hup0⟩ := hlive_up l0 hl0 hlive0
      have hle1 : Set.size (Set.filter (Map.keys s.s.launches) (fun l => isAliveSomewhere s.s l)) ≤ Set.size (Set.ofList [l0]) := by
        apply Set.size_le_of_subseteq
        intro k hk
        have hk_dom : k ∈ s.s.launches := by grind
        have hk_al : isAliveSomewhere s.s k = true := by grind
        obtain ⟨nk, hnk, hupk⟩ := (halive_up k hk_dom).mp hk_al
        have ⟨_, hst_k⟩ := hup_live nk hnk k hk_dom hupk
        have hlive_k : Live (launchOf s.s k) := by grind
        have h1 := inv.table.latest k hk_dom hlive_k
        have h2 := inv.table.latest l0 hl0 hlive0
        have heq : k = l0 := by omega
        subst heq; simp
      have hge1 : Set.size (Set.ofList [l0]) ≤ Set.size (Set.filter (Map.keys s.s.launches) (fun l => isAliveSomewhere s.s l)) := by
        apply Set.size_le_of_subseteq
        intro k hk
        have heq : k = l0 := by simpa using hk
        rw [heq]
        have hal0 : isAliveSomewhere s.s l0 = true := (halive_up l0 hl0).mpr ⟨nstar, hnstar, hup0⟩
        grind
      have hsz1 : Set.size (Set.ofList [l0]) = 1 := by
        rw [Set.size_ofList (by simp)]; rfl
      omega
    · have hnf : s.s.needed = false := by cases hn' : s.s.needed <;> simp_all
      simp only [hnf, Bool.false_eq_true, ite_false]
      obtain ⟨n0, hn0⟩ := ex.nonempty_nodes
      have hno_alive : ∀ l ∈ s.s.launches, isAliveSomewhere s.s l = false := by
        intro l hl
        by_contra ha
        have hat : isAliveSomewhere s.s l = true := by cases h' : isAliveSomewhere s.s l <;> simp_all
        obtain ⟨n, hn, hup⟩ := (halive_up l hl).mp hat
        have ⟨_, hst⟩ := hup_live n hn l hl hup
        have hlive : Live (launchOf s.s l) := by grind
        have hpl := (hnodes n0 hn0).1
        have hstep : (launchOf (plan s.s n0) l).state = (launchOf s.s l).state := by
          rw [hpl]
        have hlin : l ∈ liveLaunches s.s := (mem_liveLaunches s.s l).mpr ⟨hl, hlive⟩
        have hlkey : l ∈ Map.keys s.s.launches := by simpa using hl
        simp only [plan, hkn, hnf, Bool.not_false, ite_true, launchOf, Map.get_mapBy _ hlkey,
          show Set.mem l (liveLaunches s.s) = true by simpa using hlin, ite_true] at hstep
        grind
      have hle0 : Set.size (Set.filter (Map.keys s.s.launches) (fun l => isAliveSomewhere s.s l)) ≤ Set.size (Set.ofList ([] : _root_.List Int)) := by
        apply Set.size_le_of_subseteq
        intro k hm
        have hk_dom : k ∈ s.s.launches := by grind
        have hk_al : isAliveSomewhere s.s k = true := by grind
        have := hno_alive k hk_dom
        simp [this] at hk_al
      have hsz0 : Set.size (Set.ofList ([] : _root_.List Int)) = 0 := by
        rw [Set.size_ofList (by simp)]; rfl
      have hge0 : 0 ≤ Set.size (Set.filter (Map.keys s.s.launches) (fun l => isAliveSomewhere s.s l)) := by
        simp [Set.size_eq]
      omega
  simp [settlesAsNeeded]
  intro hkn hnodes hlost l hl hnone
  exact hgoal hkn (fun n hn => by
    have ⟨⟨⟨⟨⟨h1, h2⟩, h3⟩, h4⟩, h5⟩, h6⟩ := hnodes n hn
    exact ⟨h1, h2, h3, h4, h5, h6⟩) hlost ⟨l, hl, hnone⟩




