import Quint

/-! `specs/upgrade.qnt` 的六条安全性质对任意任务映射 `CONVERSATION`、任意次崩溃与重启、任意多步都成立。

归纳不变量核心：
1. 进程表始终仅含 `"old"` 与 `"new"`，且至多有一个不为 `"off"`；
2. 只要没有进程占用数据且仍有在途任务，或者已有 `unknown` 任务，必然已经发生过崩溃（`s.crashed = true`）；
3. 尚未运行（`none`/`queued`/`pending`）的任务 `starts = 0`，且所有任务 `starts ≤ 1`；
4. 所有非 `none` 任务都在 `runOrder` 中，因此 `promote` 在任意状态变更后都能保证任一 `queued` 任务同会话中必有活跃/待执行/未知任务。 -/

quint_module "../upgrade.qnt" (main := upgradeProtocol)
  (invariants := [upgradeInterruptsNothing, startsAtMostOnce, dataHasOneUser, drainStartsNothing,
    upgradedGatewayServesBoth, queueKeepsMoving])

#gen_steps

open Quint

abbrev procOf (s : State_) (p : String) : String := Map.get s.processes p
abbrev runOf (s : State_) (r : String) : Run := Map.get s.runs r

abbrev BusyStatus (st : String) : Prop :=
  st = "pending" ∨ st = "running" ∨ st = "stopping" ∨ st = "unknown"

structure Inv (s : State_) : Prop where
  proc_dom : ∀ p, p ∈ s.processes ↔ p = "old" ∨ p = "new"
  one_user : ¬ (procOf s "old" ≠ "off" ∧ procOf s "new" ≠ "off")
  no_drain_start : s.startedWhileDraining = false
  crashed_active : inUseBy s = Set.ofList [] → (∃ r ∈ s.runs, isActive (runOf s r) = true) → s.crashed = true
  unknown_crashed : ∀ r ∈ s.runs, (runOf s r).status = "unknown" → s.crashed = true
  starts_bound : ∀ r ∈ s.runs, (runOf s r).starts ≤ 1 ∧
    (((runOf s r).status = "none" ∨ (runOf s r).status = "queued" ∨ (runOf s r).status = "pending") →
      (runOf s r).starts = 0)
  order_dom : ∀ r ∈ s.runOrder, r ∈ s.runs
  non_none_in_order : ∀ r ∈ s.runs, (runOf s r).status ≠ "none" → r ∈ s.runOrder
  queue_moving : ∀ r ∈ s.runs, (runOf s r).status = "queued" →
    ∃ o ∈ s.runs, (runOf s o).conversation = (runOf s r).conversation ∧ BusyStatus (runOf s o).status

@[grind =] theorem isActive_iff (t : Run) : isActive t = true ↔ t.status = "running" ∨ t.status = "stopping" := by
  simp [isActive]

@[grind =] theorem mem_inUseBy (s : State_) (p : String) :
    p ∈ inUseBy s ↔ p ∈ s.processes ∧ procOf s p ≠ "off" := by
  simp [inUseBy, procOf]

theorem Inv.initial {CONVERSATION CRASHES RESTARTS gw} :
    Inv (initialState (CONVERSATION := CONVERSATION) gw CRASHES RESTARTS) := by
  refine ⟨?_, ?_, rfl, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro p
    simp only [initialState]
    by_cases h1 : p = "old"
    · subst p; simp; decide
    · by_cases h2 : p = "new"
      · subst p; simp; decide
      · simp [h1, h2, Map.ofList, Map.empty]
  · simp [initialState, procOf]; decide
  · intro _ ⟨r, hr, hact⟩; grind [initialState]
  · intro r hr hu; grind [initialState]
  · intro r hr; grind [initialState]
  · intro r hr; simp [initialState] at hr
  · intro r hr hnn; grind [initialState]
  · intro r hr hq; grind [initialState]

theorem Inv.promote_pres {s : State_} {conv : String}
    (hproc : ∀ p, p ∈ s.processes ↔ p = "old" ∨ p = "new")
    (hone : ¬ (procOf s "old" ≠ "off" ∧ procOf s "new" ≠ "off"))
    (hnd : s.startedWhileDraining = false)
    (hca : inUseBy s = Set.ofList [] → (∃ r ∈ s.runs, isActive (runOf s r) = true) → s.crashed = true)
    (huc : ∀ r ∈ s.runs, (runOf s r).status = "unknown" → s.crashed = true)
    (hst : ∀ r ∈ s.runs, (runOf s r).starts ≤ 1 ∧
      (((runOf s r).status = "none" ∨ (runOf s r).status = "queued" ∨ (runOf s r).status = "pending") →
        (runOf s r).starts = 0))
    (hod : ∀ r ∈ s.runOrder, r ∈ s.runs)
    (hnno : ∀ r ∈ s.runs, (runOf s r).status ≠ "none" → r ∈ s.runOrder)
    (hqm : ∀ r ∈ s.runs, (runOf s r).conversation ≠ conv → (runOf s r).status = "queued" →
      ∃ o ∈ s.runs, (runOf s o).conversation = (runOf s r).conversation ∧ BusyStatus (runOf s o).status) :
    Inv (promote s conv) := by
  unfold promote
  dsimp only
  set mine := Quint.List.select s.runOrder (fun r => decide ((runOf s r).conversation = conv))
  set busyList := Quint.List.select mine (fun r => isActive (runOf s r) ||
    Set.mem (runOf s r).status (Set.ofList ["pending", "unknown"]))
  set waiting := Quint.List.select mine (fun r => decide ((runOf s r).status = "queued"))
  by_cases hcond : (decide (Quint.List.length busyList > 0) || decide (Quint.List.length waiting = 0)) = true
  · simp only [hcond, ite_true]
    refine ⟨hproc, hone, hnd, hca, huc, hst, hod, hnno, fun r hr hq => ?_⟩
    by_cases hrc : (runOf s r).conversation = conv
    · simp only [Bool.or_eq_true, decide_eq_true_eq] at hcond
      rcases hcond with hbl | hwl
      · cases hbl' : busyList with
        | nil => rw [hbl'] at hbl; simp [Quint.List.length] at hbl
        | cons o _ =>
          have ho_mem : o ∈ busyList := by rw [hbl']; simp
          have ho_mine : o ∈ mine := (_root_.List.mem_filter.mp ho_mem).1
          have ho_busy := (_root_.List.mem_filter.mp ho_mem).2
          have ho_ord : o ∈ s.runOrder := (_root_.List.mem_filter.mp ho_mine).1
          have ho_conv : (runOf s o).conversation = conv := by
            simpa using (_root_.List.mem_filter.mp ho_mine).2
          refine ⟨o, hod o ho_ord, by rw [ho_conv, hrc], ?_⟩
          grind
      · have hr_ord : r ∈ s.runOrder := hnno r hr (by rw [hq]; decide)
        have hr_mine : r ∈ mine := _root_.List.mem_filter.mpr ⟨hr_ord, by simp [hrc]⟩
        have hr_wait : r ∈ waiting := _root_.List.mem_filter.mpr ⟨hr_mine, by simp [hq]⟩
        cases hwl' : waiting with
        | nil => rw [hwl'] at hr_wait; simp at hr_wait
        | cons _ _ => rw [hwl'] at hwl; simp [Quint.List.length] at hwl; omega
    · exact hqm r hr hrc hq
  · have hcf : (decide (Quint.List.length busyList > 0) || decide (Quint.List.length waiting = 0)) = false := by
      cases h' : (decide (Quint.List.length busyList > 0) || decide (Quint.List.length waiting = 0)) <;> simp_all
    simp only [hcf]
    cases hwl' : waiting with
    | nil => simp [hwl', Quint.List.length] at hcf
    | cons w ws =>
      have hw_mem : w ∈ waiting := by rw [hwl']; simp
      have hw_mine : w ∈ mine := (_root_.List.mem_filter.mp hw_mem).1
      have hw_q : (runOf s w).status = "queued" := by simpa using (_root_.List.mem_filter.mp hw_mem).2
      have hw_ord : w ∈ s.runOrder := (_root_.List.mem_filter.mp hw_mine).1
      have hw_dom : w ∈ s.runs := hod w hw_ord
      have hw_conv : (runOf s w).conversation = conv := by simpa using (_root_.List.mem_filter.mp hw_mine).2
      simp only [Quint.List.head, _root_.List.headD_cons]
      refine ⟨hproc, hone, hnd, ?_, ?_, ?_, ?_, ?_, ?_⟩
      · intro huse ⟨r, hr, hact⟩
        apply hca huse
        by_cases hrw : r = w
        · subst r; grind
        · exact ⟨r, by grind, by grind⟩
      · intro r hr hu
        by_cases hrw : r = w
        · subst r; grind
        · exact huc r (by grind) (by grind)
      · intro r hr
        by_cases hrw : r = w
        · subst r
          have ⟨h1, h2⟩ := hst w hw_dom
          have h0 : (runOf s w).starts = 0 := h2 (Or.inr (Or.inl hw_q))
          grind
        · have := hst r (by grind)
          grind
      · intro r hr; have := hod r hr; grind
      · intro r hr hnn
        by_cases hrw : r = w
        · subst r; exact hw_ord
        · exact hnno r (by grind) (by grind)
      · intro r hr hq
        by_cases hrc : (runOf s r).conversation = conv
        · refine ⟨w, by grind, ?_, ?_⟩
          · by_cases hrw : r = w
            · subst r; rfl
            · grind
          · left; grind
        · have hrw : r ≠ w := fun e => hrc (e ▸ hw_conv)
          have hr_dom : r ∈ s.runs := by grind
          have hq' : (runOf s r).status = "queued" := by grind
          obtain ⟨o, ho, hoc, hob⟩ := hqm r hr_dom hrc hq'
          have how : o ≠ w := fun e => hrc (by rw [← hoc, e, hw_conv])
          refine ⟨o, by grind, by grind, ?_⟩
          rcases hob with h1 | h1 | h1 | h1
          · left; grind
          · right; left; grind
          · right; right; left; grind
          · right; right; right; grind

set_option maxHeartbeats 4000000 in
theorem reachable_inv : ∀ {CRASHES RESTARTS CONVERSATION}
    (th : Theory CRASHES RESTARTS CONVERSATION) s,
    (relationalTransitionSystem CRASHES RESTARTS CONVERSATION).reachable th s → Inv s.s := by
  refine reachable_induction (fun _ s => Inv s.s) (fun _ _ _ h => ?_) (fun _ s _ _ inv h => ?_)
  · cases h; exact Inv.initial
  cases h
  case Submit r hr hon hnone =>
    obtain ⟨hproc, hone, hnd, hca, huc, hst, hod, hnno, hqm⟩ := inv
    have hr_dom : r ∈ s.s.runs := by simpa using hr
    unfold setStatus
    apply Inv.promote_pres
    · exact hproc
    · exact hone
    · exact hnd
    · intro huse ⟨x, hx, hact⟩
      apply hca huse
      by_cases hxr : x = r
      · subst x; grind
      · exact ⟨x, by grind, by grind⟩
    · intro x hx hu
      by_cases hxr : x = r
      · subst x; grind
      · exact huc x (by grind) (by grind)
    · intro x hx
      by_cases hxr : x = r
      · subst x
        have ⟨h1, h2⟩ := hst r hr_dom
        have h0 : (runOf s.s r).starts = 0 := h2 (Or.inl hnone)
        grind
      · have := hst x (by grind); grind
    · intro x hx
      rcases _root_.List.mem_append.mp hx with hx | hx
      · have := hod x hx; grind
      · simp only [_root_.List.mem_singleton] at hx; subst x; grind
    · intro x hx hnn
      by_cases hxr : x = r
      · subst x; exact _root_.List.mem_append_right _ (by simp)
      · exact _root_.List.mem_append_left _ (hnno x (by grind) (by grind))
    · intro x hx hxc hxq
      have hxr : x ≠ r := fun e => hxc (by grind)
      obtain ⟨o, ho, hoc, hob⟩ := hqm x (by grind) (by grind)
      have hor : o ≠ r := fun e => by rw [e, hnone] at hob; simp [BusyStatus] at hob
      refine ⟨o, by grind, by grind, ?_⟩
      rcases hob with h1 | h1 | h1 | h1
      · left; grind
      · right; left; grind
      · right; right; left; grind
      · right; right; right; grind
  case Stop r hr hon hst_mem =>
    obtain ⟨hproc, hone, hnd, hca, huc, hst, hod, hnno, hqm⟩ := inv
    have hr_dom : r ∈ s.s.runs := by simpa using hr
    unfold setStatus
    apply Inv.promote_pres
    · exact hproc
    · exact hone
    · exact hnd
    · intro huse ⟨x, hx, hact⟩
      apply hca huse
      by_cases hxr : x = r
      · subst x
        by_cases hrun : (runOf s.s r).status = "running"
        · exact ⟨r, hr_dom, by simp [isActive_iff, hrun]⟩
        · grind
      · exact ⟨x, by grind, by grind⟩
    · intro x hx hu
      by_cases hxr : x = r
      · subst x; by_cases hrun : (runOf s.s r).status = "running" <;> grind
      · exact huc x (by grind) (by grind)
    · intro x hx
      by_cases hxr : x = r
      · subst x
        have ⟨h1, _⟩ := hst r hr_dom
        by_cases hrun : (runOf s.s r).status = "running" <;> grind
      · have := hst x (by grind); grind
    · intro x hx; have := hod x hx; grind
    · intro x hx hnn
      by_cases hxr : x = r
      · subst x
        have : (runOf s.s r).status ≠ "none" := by grind
        exact hnno r hr_dom this
      · exact hnno x (by grind) (by grind)
    · intro x hx hxc hxq
      have hxr : x ≠ r := fun e => hxc (by grind)
      obtain ⟨o, ho, hoc, hob⟩ := hqm x (by grind) (by grind)
      have hor : o ≠ r := fun e => hxc (by grind)
      refine ⟨o, by grind, by grind, ?_⟩
      rcases hob with h1 | h1 | h1 | h1
      · left; grind
      · right; left; grind
      · right; right; left; grind
      · right; right; right; grind
  case StartTurn p r hp hr hserv hpend =>
    obtain ⟨hproc, hone, hnd, hca, huc, hst, hod, hnno, hqm⟩ := inv
    have hr_dom : r ∈ s.s.runs := by simpa using hr
    have hp_dom : p ∈ s.s.processes := by simpa using hp
    have huse_ne : inUseBy s.s ≠ Set.ofList [] := by
      intro hemp
      have hpin : p ∈ inUseBy s.s := (mem_inUseBy s.s p).mpr ⟨hp_dom, by simp [procOf, hserv]⟩
      rw [hemp] at hpin; simp at hpin
    refine ⟨hproc, hone, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    · simp [hnd, hserv]
    · intro huse _; exact absurd huse huse_ne
    · intro x hx hu
      by_cases hxr : x = r
      · subst x; grind
      · exact huc x (by grind) (by grind)
    · intro x hx
      by_cases hxr : x = r
      · subst x
        have ⟨_, h2⟩ := hst r hr_dom
        have h0 : (runOf s.s r).starts = 0 := h2 (Or.inr (Or.inr hpend))
        grind
      · have := hst x (by grind); grind
    · intro x hx; have := hod x hx; grind
    · intro x hx hnn
      by_cases hxr : x = r
      · subst x; exact hnno r hr_dom (by rw [hpend]; decide)
      · exact hnno x (by grind) (by grind)
    · intro x hx hxq
      have hxr : x ≠ r := by intro e; subst x; grind
      obtain ⟨o, ho, hoc, hob⟩ := hqm x (by grind) (by grind)
      by_cases hor : o = r
      · subst o
        exact ⟨r, by grind, by grind, by right; left; grind⟩
      · refine ⟨o, by grind, by grind, ?_⟩
        rcases hob with h1 | h1 | h1 | h1
        · left; grind
        · right; left; grind
        · right; right; left; grind
        · right; right; right; grind
  case DrainingWorkerIdles =>
    exact inv
  case TurnFinished r hr huse hact =>
    obtain ⟨hproc, hone, hnd, hca, huc, hst, hod, hnno, hqm⟩ := inv
    have hr_dom : r ∈ s.s.runs := by simpa using hr
    unfold setStatus
    apply Inv.promote_pres
    · exact hproc
    · exact hone
    · exact hnd
    · intro hu _; exact absurd hu huse
    · intro x hx hu
      by_cases hxr : x = r
      · subst x; by_cases hs : (runOf s.s r).status = "stopping" <;> grind
      · exact huc x (by grind) (by grind)
    · intro x hx
      by_cases hxr : x = r
      · subst x
        have ⟨h1, _⟩ := hst r hr_dom
        by_cases hs : (runOf s.s r).status = "stopping" <;> grind
      · have := hst x (by grind); grind
    · intro x hx; have := hod x hx; grind
    · intro x hx hnn
      by_cases hxr : x = r
      · subst x; exact hnno r hr_dom (by grind)
      · exact hnno x (by grind) (by grind)
    · intro x hx hxc hxq
      have hxr : x ≠ r := fun e => hxc (by grind)
      obtain ⟨o, ho, hoc, hob⟩ := hqm x (by grind) (by grind)
      have hor : o ≠ r := fun e => hxc (by grind)
      refine ⟨o, by grind, by grind, ?_⟩
      rcases hob with h1 | h1 | h1 | h1
      · left; grind
      · right; left; grind
      · right; right; left; grind
      · right; right; right; grind
  case Drain p hp hserv hres =>
    obtain ⟨hproc, hone, hnd, hca, huc, hst, hod, hnno, hqm⟩ := inv
    have hp_dom : p ∈ s.s.processes := by simpa using hp
    refine ⟨by grind, by grind, hnd, ?_, huc, hst, hod, hnno, hqm⟩
    intro huse _
    have hpin : p ∈ inUseBy { s.s with processes := Map.put s.s.processes p "draining" } := by
      simp [mem_inUseBy, procOf]
    rw [huse] at hpin; simp at hpin
  case ExitDrained p hp hdrain hnotip =>
    obtain ⟨hproc, hone, hnd, hca, huc, hst, hod, hnno, hqm⟩ := inv
    have hnoact : ∀ r ∈ s.s.runs, isActive (runOf s.s r) = false := by
      intro r hr
      by_contra h1
      have ht : isActive (runOf s.s r) = true := by cases h' : isActive (runOf s.s r) <;> simp_all
      apply hnotip
      simp only [isTurnInProgress, Set.exists_eq_true]
      exact ⟨r, by simpa using hr, ht⟩
    refine ⟨by grind, by grind, hnd, ?_, huc, hst, hod, hnno, hqm⟩
    intro _ ⟨r, hr, hact⟩
    have := hnoact r hr
    simp [this] at hact
  case Crash p hp hcr hne =>
    obtain ⟨_, _, _, _, _, _, _, _, _⟩ := inv
    constructor <;> grind
  case Start p hp hoff =>
    cases hfail : (decide (inUseBy s.s ≠ Set.ofList []) || decide (Map.get VERSION p < s.s.dataVersion)) with
    | true =>
      simp only [ite_true]; exact inv
    | false =>
      simp only [Bool.false_eq_true, ite_false]
      have huse0 : inUseBy s.s = Set.ofList [] := by grind
      obtain ⟨hproc, hone, hnd, hca, huc, hst, hod, hnno, hqm⟩ := inv
      have hp_dom : p ∈ s.s.processes := by simpa using hp
      have hall_off : ∀ q ∈ s.s.processes, procOf s.s q = "off" := by
        intro q hq
        by_contra hne
        have hqin : q ∈ inUseBy s.s := (mem_inUseBy s.s q).mpr ⟨hq, hne⟩
        rw [huse0] at hqin; simp at hqin
      have huse_ne : inUseBy { s.s with
          processes := Map.put s.s.processes p "serving",
          dataVersion := Map.get VERSION p,
          runs := Map.mapBy (Map.keys s.s.runs) fun r =>
            if isActive (runOf s.s r) = true then { runOf s.s r with status := "unknown" } else runOf s.s r } ≠ Set.ofList [] := by
        intro hemp
        have hpin : p ∈ inUseBy { s.s with
            processes := Map.put s.s.processes p "serving",
            dataVersion := Map.get VERSION p,
            runs := Map.mapBy (Map.keys s.s.runs) fun r =>
              if isActive (runOf s.s r) = true then { runOf s.s r with status := "unknown" } else runOf s.s r } := by
          simp [mem_inUseBy, procOf]
        rw [hemp] at hpin; simp at hpin
      refine ⟨by grind, ?_, hnd, fun hu _ => absurd hu huse_ne, ?_, ?_, ?_, ?_, ?_⟩
      · intro ⟨h1, h2⟩
        have ho := hall_off "old" ((hproc "old").mpr (Or.inl rfl))
        have hn := hall_off "new" ((hproc "new").mpr (Or.inr rfl))
        grind
      · intro r hr hu
        have hr' : r ∈ s.s.runs := by grind
        by_cases hact : isActive (runOf s.s r) = true
        · exact hca huse0 ⟨r, hr', hact⟩
        · exact huc r hr' (by grind)
      · intro r hr
        have hr' : r ∈ s.s.runs := by grind
        have ⟨h1, h2⟩ := hst r hr'
        by_cases hact : isActive (runOf s.s r) = true <;> grind
      · intro r hr; have := hod r hr; grind
      · intro r hr hnn
        have hr' : r ∈ s.s.runs := by grind
        by_cases hact : isActive (runOf s.s r) = true
        · exact hnno r hr' (by grind)
        · exact hnno r hr' (by grind)
      · intro r hr hq
        have hr' : r ∈ s.s.runs := by grind
        have hq' : (runOf s.s r).status = "queued" := by
          by_cases hact : isActive (runOf s.s r) = true <;> grind
        obtain ⟨o, ho, hoc, hob⟩ := hqm r hr' hq'
        refine ⟨o, by grind, ?_, ?_⟩
        · by_cases hact : isActive (runOf s.s o) = true <;> grind
        · by_cases hact : isActive (runOf s.s o) = true
          · right; right; right; grind
          · rcases hob with h1 | h1 | h1 | h1
            · left; grind
            · right; left; grind
            · right; right; left; grind
            · right; right; right; grind
  case UpgradeGateway =>
    obtain ⟨hproc, hone, hnd, hca, huc, hst, hod, hnno, hqm⟩ := inv
    exact ⟨hproc, hone, hnd, hca, huc, hst, hod, hnno, hqm⟩

theorem upgradeInterruptsNothing_holds : holds% upgradeInterruptsNothing := by
  intro _ _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : (∃ r ∈ s.s.runs, (runOf s.s r).status = "unknown") → s.s.crashed = true := by
    rintro ⟨r, hr, hu⟩
    exact inv.unknown_crashed r hr hu
  simp [upgradeInterruptsNothing]
  intro r hr hu
  exact hgoal ⟨r, hr, hu⟩

theorem startsAtMostOnce_holds : holds% startsAtMostOnce := by
  intro _ _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : ∀ r ∈ s.s.runs, (runOf s.s r).starts ≤ 1 := fun r hr => (inv.starts_bound r hr).1
  simp [startsAtMostOnce]
  exact hgoal

theorem dataHasOneUser_holds : holds% dataHasOneUser := by
  intro _ _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : Set.size (inUseBy s.s) ≤ 1 := by
    by_cases ho : procOf s.s "old" = "off"
    · have hle : Set.size (inUseBy s.s) ≤ Set.size (Set.ofList ["new"]) :=
        Set.size_le_of_subseteq fun p hp => by
          have ⟨hpd, hpne⟩ := (mem_inUseBy s.s p).mp hp
          rcases (inv.proc_dom p).mp hpd with rfl | rfl
          · exact absurd ho hpne
          · simp
      rw [Set.size_ofList (by simp)] at hle
      exact hle
    · have hn : procOf s.s "new" = "off" := by
        by_contra hne; exact inv.one_user ⟨ho, hne⟩
      have hle : Set.size (inUseBy s.s) ≤ Set.size (Set.ofList ["old"]) :=
        Set.size_le_of_subseteq fun p hp => by
          have ⟨hpd, hpne⟩ := (mem_inUseBy s.s p).mp hp
          rcases (inv.proc_dom p).mp hpd with rfl | rfl
          · simp
          · exact absurd hn hpne
      rw [Set.size_ofList (by simp)] at hle
      exact hle
  simp [dataHasOneUser]
  exact hgoal

theorem drainStartsNothing_holds : holds% drainStartsNothing := by
  intro _ _ _ th s h
  have inv := reachable_inv th s h
  simp [drainStartsNothing]
  exact inv.no_drain_start

theorem upgradedGatewayServesBoth_holds : holds% upgradedGatewayServesBoth := by
  intro _ _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : ∀ p, s.s.gatewayVersion = 2 → p ∈ s.s.processes → canConnect s.s p = true := by
    intro p hgw hp
    rcases (inv.proc_dom p).mp hp with rfl | rfl <;> (simp [canConnect, VERSION, hgw]; decide)
  simp [upgradedGatewayServesBoth]
  exact hgoal

theorem queueKeepsMoving_holds : holds% queueKeepsMoving := by
  intro _ _ _ th s h
  have inv := reachable_inv th s h
  simp [queueKeepsMoving]
  exact inv.queue_moving
