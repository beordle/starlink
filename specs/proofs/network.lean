import Quint

/-! `specs/network.qnt` 的全部性质，对任意多的副本、Agent、指令、故障和步数都成立。

归纳不变量 `Inv` 分两半：连接与凭证的规律（`Links`），账本、在途请求与回执的规律（`Ledger`）；
`Inv.serving` 把两半连起来：副本正等着的调用，都来自它此刻记着的那条连接。
模型里限制规模的次数（`connects`、`crashes` 等），证明一概没有用到。 -/

quint_module "../network.qnt" (main := networkProtocol)
  (invariants := [executesAtMostOnce, settledOutcomeIsTrue, onlyCurrentConnectionClaims, endedCredentialIsShutOut,
    liveConnectionIsServed, revocationIsContained, supersededNeverWrites, claimIsExclusive])

#gen_steps

open Quint

abbrev rowOf (s : State_) (c : String) : Row := Map.get s.rows c
abbrev callOf (s : State_) (p c : String) : Call := Map.get s.calls (p, c)
abbrev receiptOf (s : State_) (c : String) : String := Map.get s.receipts c
abbrev registryOf (s : State_) (a : String) : Registration := Map.get s.registry a
abbrev hostOf (s : State_) (a : String) : Host := Map.get s.hosts a
abbrev sessionOf (s : State_) (p a : String) : Session := Map.get s.sessions (p, a)

/-- 连接与凭证。 -/
structure Links (s : State_) : Prop where
  behind : ∀ p a, 0 ≤ (sessionOf s p a).generation ∧ (sessionOf s p a).generation ≤ (registryOf s a).generation
  hosts : ∀ a, 0 ≤ (hostOf s a).generation ∧ (hostOf s a).generation ≤ (registryOf s a).generation
  fresh : ∀ p a, 0 < (sessionOf s p a).generation →
    (sessionOf s p a).generation = (registryOf s a).generation →
    (sessionOf s p a).credential = (registryOf s a).credential
  issued : ∀ a, 0 ≤ (registryOf s a).issued ∧
    ((registryOf s a).credential = 0 ∨ (registryOf s a).credential = (registryOf s a).issued)
  held : ∀ a, (hostOf s a).pod ≠ "" → 0 < (hostOf s a).credential
  ended : ∀ a, ∀ k ∈ Map.get s.ended a, 1 ≤ k ∧ k ≤ (registryOf s a).issued ∧ k ≠ (registryOf s a).credential
  alone : ∀ p q a, 0 < (sessionOf s p a).generation →
    (sessionOf s p a).generation = (sessionOf s q a).generation → p = q
  served : ∀ a, (hostOf s a).pod ≠ "" → (hostOf s a).credential = (registryOf s a).credential →
    0 < (hostOf s a).generation ∧ (registryOf s a).generation = (hostOf s a).generation ∧
      (sessionOf s (hostOf s a).pod a).generation = (hostOf s a).generation
  trespassed : ∀ a, a ∉ s.trespassed

/-- 一条指令从来没有派发过。 -/
abbrev Untouched (PODS : Set String) (s : State_) (c : String) : Prop :=
  receiptOf s c = "none" ∧ (∀ p ∈ PODS, (callOf s p c).op = "none") ∧ ∀ m ∈ s.late, m.cmd ≠ c

/-- 账本、在途请求与回执。 -/
structure Ledger (PODS : Set String) (s : State_) : Prop where
  calls : ∀ p c, (p, c) ∈ s.calls ↔ p ∈ PODS ∧ c ∈ s.rows
  listed : ∀ c ∈ s.mailbox, c ∈ s.rows
  unlisted : ∀ c ∈ s.rows, c ∉ s.mailbox → (rowOf s c).status = "absent"
  late : ∀ m ∈ s.late, m.cmd ∈ s.rows
  receipt : ∀ c ∈ s.rows, receiptOf s c = "none" ∨ receiptOf s c = "committed" ∨ receiptOf s c = "closed"
  silent : ∀ p ∈ PODS, ∀ c ∈ s.rows, (callOf s p c).op = "none" → (callOf s p c).reply = ""
  reply : ∀ p ∈ PODS, ∀ c ∈ s.rows,
    ((callOf s p c).reply = "committed" → receiptOf s c = "committed") ∧
    ((callOf s p c).reply = "expired" ∨ (callOf s p c).reply = "closed" → receiptOf s c = "closed")
  untouched : ∀ c ∈ s.rows, (rowOf s c).status = "absent" ∨ (rowOf s c).status = "pending" ∨
    (rowOf s c).status = "cancelled" → Untouched PODS s c
  committed : ∀ c ∈ s.rows, (rowOf s c).status = "committed" → receiptOf s c = "committed"
  closed : ∀ c ∈ s.rows, (rowOf s c).status = "expired" → receiptOf s c = "closed"
  executions : ∀ c, Map.get s.executions c ≤ 1 ∧
    (receiptOf s c ≠ "committed" → Map.get s.executions c = 0)
  cancelled : ∀ c ∈ s.rows, (rowOf s c).status = "cancelled" → c ∈ s.userCancelled ∨ agentOf s c ∈ s.everRevoked

structure Inv (PODS : Set String) (s : State_) : Prop where
  links : Links s
  ledger : Ledger PODS s
  /-- 副本正等着的调用，都来自它此刻记着的那条连接。 -/
  serving : ∀ p ∈ PODS, ∀ c ∈ s.rows, (callOf s p c).op ≠ "none" →
    0 < (callOf s p c).generation ∧ (sessionOf s p (agentOf s c)).generation = (callOf s p c).generation
  misdirected : ∀ c, c ∉ s.misdirected
  intruded : ∀ p, p ∉ s.intruded

theorem agentOf_same {s t : State_} (h : t.scenario = s.scenario) : ∀ c, agentOf t c = agentOf s c := by
  intro c; simp [agentOf, h]

theorem isCurrent_iff (s : State_) (a : String) (g : Int) :
    isCurrent s a g = true ↔ 0 < g ∧ (registryOf s a).generation = g := by simp [isCurrent]

theorem foldl_keeps {α σ} {P : σ → Prop} {l : List α} {f : σ → α → σ} {init : σ}
    (h : ∀ acc, ∀ x ∈ l, P acc → P (f acc x)) (h0 : P init) : P (Quint.List.foldl l init f) := by
  induction l generalizing init with
  | nil => exact h0
  | cons x l ih => exact ih (fun acc y hy => h acc y (by simp [hy])) (h _ x (by simp) h0)

/-- 只有账本和在途请求变了：连接一侧照旧。 -/
theorem Links.same {s t : State_} (inv : Links s) (h1 : t.registry = s.registry) (h2 : t.hosts = s.hosts)
    (h3 : t.sessions = s.sessions) (h4 : t.ended = s.ended) (h5 : t.trespassed = s.trespassed) : Links t := by
  obtain ⟨_, _, _, _, _, _, _, _, _⟩ := inv
  constructor <;> simpa only [sessionOf, registryOf, hostOf, h1, h2, h3, h4, h5]

/-- 只有连接变了：账本一侧照旧。 -/
theorem Ledger.same {PODS} {s t : State_} (inv : Ledger PODS s) (h1 : t.rows = s.rows) (h2 : t.calls = s.calls)
    (h3 : t.late = s.late) (h4 : t.receipts = s.receipts) (h5 : t.mailbox = s.mailbox)
    (h6 : t.executions = s.executions) (h7 : t.userCancelled = s.userCancelled)
    (h8 : ∀ a ∈ s.everRevoked, a ∈ t.everRevoked) (h9 : t.scenario = s.scenario) : Ledger PODS t := by
  have ha := agentOf_same h9
  obtain ⟨_, _, _, _, _, _, _, _, _, _, _, cancelled⟩ := inv
  constructor
  case cancelled => intro c hc h; rw [ha, h7]; exact (cancelled c (h1 ▸ hc) (by simpa only [rowOf, h1] using h)).imp id (h8 _)
  all_goals simpa only [rowOf, callOf, receiptOf, Untouched, h1, h2, h3, h4, h5, h6]

/-! ### 副本的步骤 -/

/-- 经当前连接派发一条指令。 -/
theorem Inv.call {PODS} {s t : State_} (inv : Inv PODS s) {p c : String} (hp : p ∈ PODS) (hc : c ∈ s.rows)
    (hl : c ∈ s.mailbox) (hw : mayWrite s p = true)
    (hcur : isCurrent s (agentOf s c) (sessionOf s p (agentOf s c)).generation = true)
    (ht : t = networkProtocol.call s p c) : Inv PODS t := by
  have hw : p ∉ s.superseded := by simpa [mayWrite] using hw
  have hcur := (isCurrent_iff _ _ _).mp hcur
  have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by subst ht; simp [networkProtocol.call, write, mayWrite, hw])
  have hwrite : write s p = s := by simp [write, mayWrite, hw]
  obtain ⟨links, ledger, serving, mis, intr⟩ := inv
  have hh := links.hosts (agentOf s c)
  have hf := links.fresh p (agentOf s c)
  obtain ⟨call, mis', hcall, hmis, ht⟩ : ∃ call : Call, ∃ mis',
      (call.op ≠ "none" ∧ call.reply = "" ∧ call.generation = (sessionOf s p (agentOf s c)).generation) ∧
      (∀ x, x ∉ mis') ∧
      t = { s with
        rows := Map.put s.rows c { rowOf s c with status := "claimed", claimedBy := call.generation }
        calls := Map.put s.calls (p, c) call, misdirected := mis' } := by
    refine ⟨callOf t p c, t.misdirected, ?_, ?_, ?_⟩ <;> subst ht <;>
      simp only [networkProtocol.call, hwrite, callOf, Map.get_put_self]
    · refine ⟨by split <;> decide, by trivial, by trivial⟩
    · grind
  refine ⟨links.same (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl),
    ?_, ?_, ?_, ?_⟩
  · clear hh hf hcur links serving mis intr hwrite hw hmis
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
    subst ht
    constructor <;> (try simp only [ha]) <;> grind
  · subst ht; simp only [ha]; grind
  · subst ht; exact hmis
  · subst ht; exact intr

theorem Inv.dispatch {PODS} {s : State_} (inv : Inv PODS s) {p a : String} (hp : p ∈ PODS)
    (hw : mayWrite s p = true) : Inv PODS (dispatchReady s p a) := by
  unfold dispatchReady
  dsimp only
  split
  · exact inv
  case isFalse hcur =>
  have hcur : isCurrent s a (sessionOf s p a).generation = true := by simpa using hcur
  refine (foldl_keeps (P := fun acc => Inv PODS acc ∧ acc.scenario = s.scenario ∧ acc.mailbox = s.mailbox ∧
    acc.sessions = s.sessions ∧ acc.registry = s.registry ∧ acc.superseded = s.superseded) ?_
    ⟨inv, rfl, rfl, rfl, rfl, rfl⟩).1
  rintro acc c hc ⟨ih, h1, h2, h3, h4, h5⟩
  split
  case isFalse => exact ⟨ih, h1, h2, h3, h4, h5⟩
  case isTrue h =>
    simp only [Bool.and_eq_true, decide_eq_true_eq] at h
    have ha := agentOf_same h1 c
    have hw' : mayWrite acc p = true := by simpa [mayWrite, h5] using hw
    refine ⟨ih.call hp (ih.ledger.listed c (h2 ▸ hc)) (h2 ▸ hc) hw' ?_ rfl, ?_⟩
    · rw [ha, h.1.1.1]; simpa only [isCurrent, sessionOf, h3, h4] using hcur
    · simp only [networkProtocol.call, write, hw', ite_true]; exact ⟨h1, h2, h3, h4, h5⟩

/-- 不再等一次调用。 -/
theorem Inv.abandon {PODS} {s t : State_} (inv : Inv PODS s) {p c : String} (hp : p ∈ PODS) (hc : c ∈ s.rows)
    (ht : t = networkProtocol.abandon s p c) : Inv PODS t := by
  obtain ⟨late, hlate, ht⟩ : ∃ late, (∀ m ∈ late, m ∈ s.late ∨ m.cmd = c ∧ (callOf s p c).op ≠ "none") ∧
      t = { s with calls := Map.put s.calls (p, c) NO_CALL, late := late } :=
    ⟨(networkProtocol.abandon s p c).late, by grind [networkProtocol.abandon], ht⟩
  have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by subst ht; rfl)
  obtain ⟨links, ledger, serving, mis, intr⟩ := inv
  refine ⟨links.same (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl),
    ?_, ?_, ?_, ?_⟩
  · obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
    subst ht
    constructor <;> (try simp only [ha]) <;> grind [NO_CALL]
  · subst ht; simp only [ha]; grind [NO_CALL]
  · subst ht; exact mis
  · subst ht; exact intr

/-- 一行换一种说法，说法须与回执相符。 -/
theorem Inv.restate {PODS} {s t : State_} (inv : Inv PODS s) {c : String} {row : Row} (hc : c ∈ s.rows)
    (hl : c ∈ s.mailbox)
    (h : row.status = "claimed" ∨ row.status = "unconfirmed" ∨
      row.status = "committed" ∧ receiptOf s c = "committed" ∨ row.status = "expired" ∧ receiptOf s c = "closed")
    (ht : t = { s with rows := Map.put s.rows c row }) : Inv PODS t := by
  have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by subst ht; rfl)
  obtain ⟨links, ledger, serving, mis, intr⟩ := inv
  refine ⟨links.same (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl),
    ?_, ?_, ?_, ?_⟩
  · obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
    subst ht
    constructor <;> (try simp only [ha]) <;> grind
  · subst ht; simp only [ha]; grind
  · subst ht; exact mis
  · subst ht; exact intr

/-- 副本这一侧放弃一条连接之前：在途的调用都已放弃，连接本身还记着。 -/
structure Released (PODS : Set String) (s : State_) (p a : String) (t : State_) : Prop where
  inv : Inv PODS t
  quiet : ∀ c ∈ t.rows, agentOf t c = a → (callOf t p c).op = "none"
  scenario : t.scenario = s.scenario
  registry : t.registry = s.registry
  hosts : t.hosts = s.hosts
  sessions : t.sessions = s.sessions
  ended : t.ended = s.ended
  superseded : t.superseded = s.superseded
  rows : ∀ c, c ∈ t.rows ↔ c ∈ s.rows

theorem released_fold {PODS} {s : State_} (inv : Inv PODS s) {p a : String} (hp : p ∈ PODS)
    {l : _root_.List String} (hl : ∀ c ∈ l, c ∈ s.rows ∧ c ∈ s.mailbox) {f : State_ → String → State_}
    (hf : ∀ acc c, f acc c = networkProtocol.abandon acc p c ∨
      ∃ row : Row, row.status = "unconfirmed" ∧ f acc c =
        { networkProtocol.abandon acc p c with rows := Map.put (networkProtocol.abandon acc p c).rows c row })
    (hall : ∀ c ∈ s.mailbox, agentOf s c = a → c ∈ l ∨ (callOf s p c).op = "none") :
    Released PODS s p a (Quint.List.foldl l s f) := by
  -- 处理过的前缀里，调用都已放弃，而且不会再回来。
  suffices h : ∀ (l : _root_.List String) (acc : State_), (∀ c ∈ l, c ∈ s.rows ∧ c ∈ s.mailbox) → Inv PODS acc →
      acc.mailbox = s.mailbox ∧ acc.scenario = s.scenario ∧ acc.registry = s.registry ∧ acc.hosts = s.hosts ∧
        acc.sessions = s.sessions ∧ acc.ended = s.ended ∧ acc.superseded = s.superseded ∧
        (∀ c, c ∈ acc.rows ↔ c ∈ s.rows) →
      (∀ c ∈ s.mailbox, agentOf s c = a → c ∈ l ∨ (callOf acc p c).op = "none") →
      Released PODS s p a (Quint.List.foldl l acc f) by
    exact h l s hl inv ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, by simp⟩ hall
  intro l
  induction l with
  | nil =>
    rintro acc - ih ⟨h1, h2, h3, h4, h5, h6, h7, h8⟩ hall
    refine ⟨ih, fun c hc ha => ?_, h2, h3, h4, h5, h6, h7, h8⟩
    show (callOf acc p c).op = "none"
    by_cases hm : c ∈ s.mailbox
    · have := hall c hm (by rw [← agentOf_same h2]; exact ha)
      simpa using this
    · have := ih.ledger.untouched c hc (Or.inl (ih.ledger.unlisted c hc (h1 ▸ hm)))
      exact this.2.1 p hp
  | cons x l ihl =>
    rintro acc hl ih ⟨h1, h2, h3, h4, h5, h6, h7, h8⟩ hall
    have hx := hl x (by simp)
    have left := ih.abandon hp ((h8 x).mpr hx.1) rfl
    have quiet : ∀ c, (callOf (networkProtocol.abandon acc p x) p c).op = "none" ∨
        x ≠ c ∧ callOf (networkProtocol.abandon acc p x) p c = callOf acc p c := by
      intro c
      simp only [callOf, networkProtocol.abandon]
      by_cases hxc : x = c
      · subst hxc; simp [NO_CALL]
      · right; exact ⟨hxc, Map.get_put_of_ne _ (by simp [hxc])⟩
    refine ihl (f acc x) (fun c hc => hl c (by simp [hc])) ?_ ?_ ?_
    · rcases hf acc x with h | ⟨row, hrow, h⟩ <;> rw [h]
      · exact left
      · exact left.restate (c := x) ((h8 x).mpr hx.1) (h1 ▸ hx.2) (Or.inr (Or.inl hrow)) rfl
    · rcases hf acc x with h | ⟨row, hrow, h⟩ <;> rw [h]
      · exact ⟨h1, h2, h3, h4, h5, h6, h7, h8⟩
      · refine ⟨h1, h2, h3, h4, h5, h6, h7, fun c => ?_⟩
        show c ∈ Map.put acc.rows x row ↔ _
        rw [Map.mem_put, h8]; grind
    · intro c hc ha
      have h0 : callOf (f acc x) p c = callOf (networkProtocol.abandon acc p x) p c := by
        rcases hf acc x with h | ⟨row, hrow, h⟩ <;> rw [h]
      rw [h0]
      have := hall c hc ha
      have := quiet c
      grind

/-- 若干连接在副本这一侧作废，没有别的变化；宿主机若正连在那里，必须随之掉线。 -/
theorem Inv.unlink {PODS} {s t : State_} (inv : Inv PODS s) {hosts : Map String Host}
    {sessions : Map (String × String) Session} {n : Int}
    (hh : ∀ b, Map.get hosts b = hostOf s b ∨ Map.get hosts b = { hostOf s b with pod := "" })
    (cut : ∀ q b, Map.get sessions (q, b) = sessionOf s q b ∨
      Map.get sessions (q, b) = NO_SESSION ∧
      (q ∈ PODS → ∀ c ∈ s.rows, agentOf s c = b → (callOf s q c).op = "none") ∧
      ((Map.get hosts b).pod ≠ "" → (Map.get hosts b).credential = (registryOf s b).credential →
        (Map.get hosts b).pod ≠ q))
    (ht : t = { s with hosts := hosts, sessions := sessions, crashes := n }) : Inv PODS t := by
  have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by subst ht; rfl)
  obtain ⟨links, ledger, serving, mis, intr⟩ := inv
  refine ⟨?_, ledger.same (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl)
    (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; simp) (by subst ht; rfl),
    ?_, by subst ht; exact mis, by subst ht; exact intr⟩
  · clear serving mis intr ledger
    obtain ⟨behind, hosts', fresh, issued, held, ended, alone, served, tres⟩ := links
    have hs : ∀ q b, sessionOf t q b = Map.get sessions (q, b) := by subst ht; simp
    have hho : ∀ b, hostOf t b = Map.get hosts b := by subst ht; simp
    have hr : ∀ b, registryOf t b = registryOf s b := by subst ht; simp
    have he : t.ended = s.ended := by subst ht; rfl
    have htr : t.trespassed = s.trespassed := by subst ht; rfl
    have no : NO_SESSION.generation = 0 := rfl
    have cut' : ∀ q b, sessionOf t q b = sessionOf s q b ∨ (sessionOf t q b).generation = 0 := by
      intro q b; rw [hs]; rcases cut q b with h | h
      · exact Or.inl h
      · exact Or.inr (by rw [h.1, no])
    constructor
    case behind =>
      intro q b; have h1 := cut' q b; have h2 := behind q b; rw [hr]
      grind
    case hosts =>
      intro b; have h1 := hh b; have h2 := hosts' b; rw [hho, hr]
      grind
    case fresh =>
      intro q b; have h1 := cut' q b; have h2 := fresh q b; rw [hr]
      grind
    case issued => intro b; rw [hr]; exact issued b
    case held =>
      intro b; have h1 := hh b; have h2 := held b; rw [hho]
      grind
    case ended => intro b; rw [hr, he]; exact ended b
    case alone =>
      intro q r b; have h1 := cut' q b; have h2 := cut' r b; have h3 := alone q r b
      grind
    case served =>
      intro b h1 h2
      rw [hho] at h1 h2
      rw [hr] at h2
      rw [hho, hr, hs]
      have h3 := hh b
      have h4 := cut (Map.get hosts b).pod b
      have h5 := served b
      grind
    case trespassed => rw [htr]; exact tres
  · intro q hq c hc hop
    have hc' : c ∈ s.rows := by subst ht; exact hc
    have h1 : callOf t q c = callOf s q c := by subst ht; rfl
    have h2 : sessionOf t q (agentOf t c) = Map.get sessions (q, agentOf s c) := by rw [ha]; subst ht; rfl
    rw [h1] at hop ⊢
    rw [h2]
    rcases cut q (agentOf s c) with h | h
    · rw [h]; exact serving q hq c hc' hop
    · exact absurd (h.2.1 hq c hc' rfl) hop

theorem callsOn_mem (s : State_) (p a c : String) :
    c ∈ callsOn s p a ↔ c ∈ s.mailbox ∧ agentOf s c = a ∧ (callOf s p c).op ≠ "none" := by
  simp [callsOn, Quint.List.select]

/-- 关闭连接分两步：先放弃它上面的调用，再忘掉它。 -/
theorem Inv.release {PODS} {s : State_} (inv : Inv PODS s) {p : String} (a : String) (hp : p ∈ PODS) :
    ∃ u, Released PODS s p a u ∧
      closeSession s p a = { u with sessions := Map.put u.sessions (p, a) NO_SESSION } := by
  refine ⟨_, released_fold inv hp (l := callsOn s p a) ?_ (f := _) ?_ ?_, rfl⟩
  · intro c hc; have := (callsOn_mem s p a c).mp hc; exact ⟨inv.ledger.listed c this.1, this.1⟩
  · intro acc c
    dsimp only
    split
    · exact Or.inr ⟨_, rfl, rfl⟩
    · exact Or.inl rfl
  · intro c hc ha
    by_cases h : (callOf s p c).op = "none"
    · exact Or.inr h
    · exact Or.inl ((callsOn_mem s p a c).mpr ⟨hc, ha, h⟩)

theorem cut_one {PODS} {s u : State_} {p a : String} (rel : Released PODS s p a u) (q b : String) :
    Map.get (Map.put u.sessions (p, a) NO_SESSION) (q, b) = sessionOf u q b ∨
      (p = q ∧ a = b) ∧ Map.get (Map.put u.sessions (p, a) NO_SESSION) (q, b) = NO_SESSION ∧
      (q ∈ PODS → ∀ c ∈ u.rows, agentOf u c = b → (callOf u q c).op = "none") := by
  by_cases h : p = q ∧ a = b
  · obtain ⟨rfl, rfl⟩ := h
    exact Or.inr ⟨⟨rfl, rfl⟩, by simp, fun _ => rel.quiet⟩
  · exact Or.inl (Map.get_put_of_ne _ (by simpa using h))

/-- 副本发现连接断了。宿主机已经不在这条连接上。 -/
theorem Inv.close {PODS} {s : State_} (inv : Inv PODS s) {p a : String} (hp : p ∈ PODS)
    (off : ¬ (0 < (sessionOf s p a).generation ∧ (hostOf s a).pod = p ∧
      (hostOf s a).generation = (sessionOf s p a).generation)) :
    Inv PODS (closeSession s p a) := by
  obtain ⟨u, rel, h⟩ := inv.release a hp
  have hu : hostOf u a = hostOf s a ∧ registryOf u a = registryOf s a := by
    constructor <;> simp only [hostOf, registryOf, rel.hosts, rel.registry]
  refine rel.inv.unlink (hosts := u.hosts) (n := u.crashes) (fun b => Or.inl rfl) (fun q b => ?_) h
  rcases cut_one rel q b with h | ⟨⟨rfl, rfl⟩, h1, h2⟩
  · exact Or.inl h
  · refine Or.inr ⟨h1, h2, fun h3 h4 h5 => off ?_⟩
    have := inv.links.served a (by rw [← hu.1]; exact h3) (by rw [← hu.1, ← hu.2]; exact h4)
    have h5 : (hostOf s a).pod = p := by rw [← hu.1]; exact h5
    rw [h5] at this
    exact ⟨this.2.2 ▸ this.1, h5, this.2.2.symm⟩

theorem Inv.disconnect {PODS} {s : State_} (inv : Inv PODS s) {p : String} (a : String) (hp : p ∈ PODS) :
    Inv PODS (networkProtocol.disconnect s p a) := by
  unfold networkProtocol.disconnect
  dsimp only
  split
  case isFalse h =>
    exact inv.close hp fun off => h (by simpa [and_assoc] using off)
  case isTrue =>
    obtain ⟨u, rel, h⟩ := inv.release a hp
    refine rel.inv.unlink (sessions := Map.put u.sessions (p, a) NO_SESSION)
      (hosts := Map.put s.hosts a { hostOf s a with pod := "" }) (n := u.crashes) (fun b => ?_) (fun q b => ?_) (by rw [h])
    · simp only [hostOf, rel.hosts, Map.get_put]; grind
    · rcases cut_one rel q b with h | ⟨⟨rfl, rfl⟩, h1, h2⟩
      · exact Or.inl h
      · exact Or.inr ⟨h1, h2, fun h3 => absurd (by simp) h3⟩

theorem Inv.recheck {PODS} {s : State_} (inv : Inv PODS s) {p : String} (hp : p ∈ PODS) (l : Std.ExtTreeSet String compare) :
    Inv PODS (Quint.Set.fold l s fun acc a => networkProtocol.disconnect acc p a) :=
  Set.fold_induction (P := Inv PODS) inv (by intros; rename_i h; exact h.disconnect _ hp)

/-- 连接一侧换成新的登记；账本只允许被清成“未知”，或把从未派发的取消。 -/
theorem Inv.scrub {PODS} {s t : State_} (inv : Inv PODS s)
    (links : Links t)
    (rows : ∀ c ∈ s.rows, rowOf t c = rowOf s c ∨
      (rowOf t c).status = "unconfirmed" ∧ ((rowOf s c).status = "claimed" ∨ (rowOf s c).status = "unconfirmed") ∨
      (rowOf t c).status = "cancelled" ∧ (rowOf s c).status = "pending" ∧ agentOf s c ∈ t.everRevoked)
    (dom : ∀ c, c ∈ t.rows ↔ c ∈ s.rows)
    (h2 : t.calls = s.calls) (h3 : t.late = s.late) (h4 : t.receipts = s.receipts) (h5 : t.mailbox = s.mailbox)
    (h6 : t.executions = s.executions) (h7 : t.userCancelled = s.userCancelled)
    (h8 : ∀ a ∈ s.everRevoked, a ∈ t.everRevoked) (h9 : t.scenario = s.scenario)
    (h10 : t.sessions = s.sessions) (h11 : t.misdirected = s.misdirected) (h12 : t.intruded = s.intruded) :
    Inv PODS t := by
  have ha := agentOf_same h9
  obtain ⟨-, ledger, serving, mis, intr⟩ := inv
  refine ⟨links, ?_, ?_, h11 ▸ mis, h12 ▸ intr⟩
  · clear links serving mis intr h10 h11 h12 h9
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
    have hc : ∀ p c, callOf t p c = callOf s p c := by intro p c; simp only [callOf, h2]
    have hr : ∀ c, receiptOf t c = receiptOf s c := by intro c; simp only [receiptOf, h4]
    constructor <;> (try simp only [Untouched, ha, hc, hr, h2, h3, h5, h6, h7, dom]) <;>
      (clear h2 h3 h4 h5 h6 h7 ha hc hr) <;> grind
  · intro p hp c hc
    simp only [callOf, sessionOf, ha, h2, h10]
    exact serving p hp c ((dom c).mp hc)

/-- 凭证一换或一撤，连接代次随之前进：旧连接和旧凭证从此都不是当前的。 -/
theorem Links.renew {s t : State_} (links : Links s) {a : String} {n : Int}
    (hn : n = 0 ∨ n = (registryOf s a).issued + 1 ∧ (hostOf s a).pod = "")
    {hosts : Map String Host}
    (hh : ∀ b, Map.get hosts b = hostOf s b ∨ a = b ∧ n ≠ 0 ∧ Map.get hosts b = { hostOf s b with credential := n })
    (h1 : t.registry = (endCredential s a n).registry) (h2 : t.hosts = hosts)
    (h3 : t.sessions = s.sessions) (h4 : t.ended = (endCredential s a n).ended)
    (h5 : t.trespassed = s.trespassed) : Links t := by
  obtain ⟨behind, hosts', fresh, issued, held, ended, alone, served, tres⟩ := links
  have hs : ∀ q b, sessionOf t q b = sessionOf s q b := by intro q b; simp only [sessionOf, h3]
  have hho : ∀ b, hostOf t b = Map.get hosts b := by intro b; simp only [hostOf, h2]
  have hr : ∀ b, registryOf t b = if a = b then
      { credential := n, issued := if n > 0 then n else (registryOf s a).issued,
        generation := (registryOf s a).generation + 1 } else registryOf s b := by
    intro b; simp [registryOf, h1, endCredential, Map.get_put]
  have he : ∀ b k, k ∈ Map.get t.ended b → k ∈ Map.get s.ended b ∨
      a = b ∧ k = (registryOf s a).credential ∧ (registryOf s a).credential ≠ 0 := by
    intro b k; simp only [h4, endCredential]
    grind
  clear h1 h2 h3 h4
  constructor
  case behind => intro q b; have := behind q b; rw [hs, hr]; grind
  case hosts => intro b; have := hh b; have := hosts' b; rw [hho, hr]; grind
  case fresh => intro q b; have := behind q b; have := fresh q b; rw [hs, hr]; grind
  case issued => intro b; have := issued b; rw [hr]; grind
  case held => intro b; have := hh b; have := held b; rw [hho]; grind
  case ended => intro b k hk; have := he b k hk; have := ended b k; have := issued b; rw [hr]; grind
  case alone => intro q r b; rw [hs, hs]; exact alone q r b
  case served =>
    intro b
    have h1 := hh b
    have h2 := served b
    have h3 := held b
    rw [hho, hr, hs]
    grind
  case trespassed => rw [h5]; exact tres

/-- 宿主机进程重启：在途的请求全部落空。 -/
theorem Inv.hostCrash {PODS} {s t : State_} (inv : Inv PODS s) (a : String) {n : Int}
    (ht : t = { s with
      hosts := Map.setBy s.hosts a fun host => { host with pod := "" }
      late := Quint.Set.filter s.late fun m => decide (¬ agentOf s m.cmd = a)
      calls := Map.mapBy (Map.keys s.calls) fun at_ =>
        let waited := Map.get s.calls at_
        if (agentOf s at_.2 = a ∧ ¬ waited.op = "none") ∧ waited.reply = "" then
          { waited with reply := "lost" } else waited
      crashes := n }) : Inv PODS t := by
  have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by subst ht; rfl)
  obtain ⟨links, ledger, serving, mis, intr⟩ := inv
  have hc : ∀ p ∈ PODS, ∀ c ∈ s.rows, callOf t p c = callOf s p c ∨
      (callOf s p c).op ≠ "none" ∧ callOf t p c = { callOf s p c with reply := "lost" } := by
    intro p hp c hc
    have := (ledger.calls p c).mpr ⟨hp, hc⟩
    subst ht
    simp only [callOf]
    rw [Map.get_mapBy _ (by simpa using this)]
    grind
  have dom : ∀ p c, (p, c) ∈ t.calls ↔ (p, c) ∈ s.calls := by subst ht; simp
  have hl : ∀ m ∈ t.late, m ∈ s.late := by subst ht; simp; grind
  have hho : ∀ b, hostOf t b = hostOf s b ∨ hostOf t b = { hostOf s b with pod := "" } := by
    subst ht; intro b; simp only [hostOf]; grind
  have hrow : t.rows = s.rows := by subst ht; rfl
  refine ⟨?_, ?_, ?_, by subst ht; exact mis, by subst ht; exact intr⟩
  · obtain ⟨behind, hosts', fresh, issued, held, ended, alone, served, tres⟩ := links
    have hs : t.sessions = s.sessions := by subst ht; rfl
    have hr : t.registry = s.registry := by subst ht; rfl
    have he : t.ended = s.ended := by subst ht; rfl
    have hte : t.trespassed = s.trespassed := by subst ht; rfl
    constructor <;> (try simp only [sessionOf, registryOf, hs, hr, he, hte]) <;> (try assumption)
    · intro b; have := hho b; have := hosts' b; grind
    · intro b; have := hho b; have := held b; grind
    · intro b; have := hho b; have := served b; grind
  · clear links serving mis intr hho
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
    have hr : ∀ c, receiptOf t c = receiptOf s c := by subst ht; simp
    have h5 : t.mailbox = s.mailbox := by subst ht; rfl
    have h6 : t.executions = s.executions := by subst ht; rfl
    have h7 : t.userCancelled = s.userCancelled := by subst ht; rfl
    have h8 : t.everRevoked = s.everRevoked := by subst ht; rfl
    clear ht
    constructor <;> (try simp only [Untouched, rowOf, ha, hr, h5, h6, h7, h8, hrow, dom]) <;>
      (clear h5 h6 h7 h8 ha hr hrow) <;> grind
  · intro p hp c h hop
    have h1 := hc p hp c (hrow ▸ h)
    have h2 := serving p hp c (hrow ▸ h)
    have h3 : sessionOf t p (agentOf t c) = sessionOf s p (agentOf s c) := by rw [ha]; subst ht; rfl
    rw [h3]
    grind

/-- 宿主机处理一条请求。 -/
theorem handle_cases (s : State_) (c op : String) :
    (handle s c op).reply = "committed" ∧ (handle s c op).state = s ∧ receiptOf s c = "committed" ∨
    (handle s c op).reply = "expired" ∧ (handle s c op).state = record s c "closed" ∧ receiptOf s c ≠ "committed" ∨
    (handle s c op).reply = "closed" ∧ (handle s c op).state = s ∧ receiptOf s c = "closed" ∨
    (handle s c op).reply = "committed" ∧ receiptOf s c ≠ "committed" ∧ receiptOf s c ≠ "closed" ∧
      (handle s c op).state = { record s c "committed" with
        executions := Map.setBy (record s c "committed").executions c fun n => n + 1 } := by
  unfold handle
  by_cases h1 : receiptOf s c = "committed"
  · left; simp [h1]
  · by_cases h2 : op = "reconcile"
    · right; left; simp [h1, h2]
    · by_cases h3 : receiptOf s c = "closed"
      · right; right; left; simp [h2, h3]
      · right; right; right; simp [h1, h2, h3, record]

/-- 处理之后，回执与执行次数仍然相符；指令确实派发过。 -/
theorem Inv.handle {PODS} {s : State_} (inv : Inv PODS s) {c op : String} (hc : c ∈ s.rows)
    (sent : ¬ Untouched PODS s c) : Inv PODS (networkProtocol.handle s c op).state ∧
      ((networkProtocol.handle s c op).reply = "committed" →
        receiptOf (networkProtocol.handle s c op).state c = "committed") ∧
      ((networkProtocol.handle s c op).reply = "expired" ∨ (networkProtocol.handle s c op).reply = "closed" →
        receiptOf (networkProtocol.handle s c op).state c = "closed") ∧
      (networkProtocol.handle s c op).state.calls = s.calls ∧
      (networkProtocol.handle s c op).state.rows = s.rows ∧
      (networkProtocol.handle s c op).state.scenario = s.scenario ∧
      (networkProtocol.handle s c op).state.sessions = s.sessions := by
  have known := inv.ledger.receipt c hc
  have put : ∀ (t : State_) (r : String), r = "committed" ∨ r = "closed" →
      (receiptOf s c ≠ "committed") →
      (r = "committed" → receiptOf s c ≠ "closed") →
      (∀ x, Map.get t.executions x = if c = x ∧ r = "committed" then Map.get s.executions x + 1 else Map.get s.executions x) →
      t = { record s c r with executions := t.executions } → Inv PODS t := by
    intro t r hr h1 h2 h3 ht
    have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by rw [ht]; rfl)
    have h4 : ∀ x, receiptOf t x = if c = x then r else receiptOf s x := by
      intro x; rw [ht]; simp only [receiptOf, record]; grind
    have h5 : ∀ m ∈ t.late, m ∈ s.late := by rw [ht]; simp only [record]; grind
    have hk : t.calls = s.calls := by rw [ht]; rfl
    have hw : t.rows = s.rows := by rw [ht]; rfl
    have hm : t.mailbox = s.mailbox := by rw [ht]; rfl
    have hu : t.userCancelled = s.userCancelled := by rw [ht]; rfl
    have he : t.everRevoked = s.everRevoked := by rw [ht]; rfl
    have hs : t.sessions = s.sessions := by rw [ht]; rfl
    obtain ⟨links, ledger, serving, mis, intr⟩ := inv
    refine ⟨links.same (by rw [ht]; rfl) (by rw [ht]; rfl) hs (by rw [ht]; rfl) (by rw [ht]; rfl),
      ?_, ?_, by rw [ht]; exact mis, by rw [ht]; exact intr⟩
    · clear links serving mis intr ht hs
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
      constructor <;> (try simp only [Untouched, rowOf, callOf, ha, h3, h4, hk, hw, hm, hu, he]) <;>
        (clear ha h3 h4 hk hw hm hu he) <;> grind
    · simp only [callOf, sessionOf, ha, hk, hw, hs]; exact serving
  rcases handle_cases s c op with ⟨h1, h2, h3⟩ | ⟨h1, h2, h3⟩ | ⟨h1, h2, h3⟩ | ⟨h1, h3, h4, h2⟩ <;> rw [h1, h2]
  · exact ⟨inv, fun _ => h3, by simp, rfl, rfl, rfl, rfl⟩
  · exact ⟨put _ "closed" (Or.inr rfl) h3 (by simp) (by simp [record]) rfl, by simp, by simp [receiptOf, record], rfl, rfl, rfl, rfl⟩
  · exact ⟨inv, by simp, fun _ => h3, rfl, rfl, rfl, rfl⟩
  · refine ⟨put _ "committed" (Or.inl rfl) h3 (fun _ => h4) ?_ rfl, by simp [receiptOf, record], by simp, rfl, rfl, rfl, rfl⟩
    intro x; simp only [record]; grind

/-- 改写一次在途调用：仍属同一条连接，应答与回执相符。 -/
theorem Inv.recall {PODS} {s t : State_} (inv : Inv PODS s) {p c : String} {call : Call} (hp : p ∈ PODS)
    (hc : c ∈ s.rows) (hop : (callOf s p c).op ≠ "none")
    (h1 : call.op ≠ "none") (h2 : call.generation = (callOf s p c).generation)
    (h3 : call.reply = "committed" → receiptOf s c = "committed")
    (h4 : call.reply = "expired" ∨ call.reply = "closed" → receiptOf s c = "closed")
    (ht : t = { s with calls := Map.put s.calls (p, c) call }) : Inv PODS t := by
  have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by subst ht; rfl)
  obtain ⟨links, ledger, serving, mis, intr⟩ := inv
  refine ⟨links.same (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl),
    ?_, ?_, by subst ht; exact mis, by subst ht; exact intr⟩
  · clear links serving mis intr
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
    subst ht
    constructor <;> (try simp only [ha]) <;> grind
  · subst ht; simp only [ha]; grind

/-- 收到应答，不再等它。 -/
theorem Inv.forget {PODS} {s t : State_} (inv : Inv PODS s) {p c : String} (hp : p ∈ PODS)
    (hc : c ∈ s.rows) (ht : t = { s with calls := Map.put s.calls (p, c) NO_CALL }) : Inv PODS t := by
  have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by subst ht; rfl)
  obtain ⟨links, ledger, serving, mis, intr⟩ := inv
  refine ⟨links.same (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl),
    ?_, ?_, by subst ht; exact mis, by subst ht; exact intr⟩
  · clear links serving mis intr
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
    subst ht
    constructor <;> (try simp only [ha]) <;> grind [NO_CALL]
  · subst ht; simp only [ha]; grind [NO_CALL]

/-- 登记一条从未提交过的指令。 -/
theorem Inv.register {PODS} {s t : State_} (inv : Inv PODS s) {c : String} (hc : c ∈ s.rows)
    (habs : (rowOf s c).status = "absent") {row : Row} (hrow : row.status = "pending")
    (ht : t = { s with mailbox := s.mailbox ++ [c], rows := Map.put s.rows c row }) : Inv PODS t := by
  have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by subst ht; rfl)
  obtain ⟨links, ledger, serving, mis, intr⟩ := inv
  refine ⟨links.same (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl),
    ?_, ?_, by subst ht; exact mis, by subst ht; exact intr⟩
  · clear links serving mis intr
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
    subst ht
    constructor <;> (try simp only [ha]) <;> grind
  · subst ht; simp only [ha]; grind

/-- 撤回一条还没派发的指令。 -/
theorem Inv.cancel {PODS} {s t : State_} (inv : Inv PODS s) {c : String} (hc : c ∈ s.rows)
    (hpen : (rowOf s c).status = "pending") {row : Row} (hrow : row.status = "cancelled")
    (ht : t = { s with
      rows := Map.put s.rows c row
      userCancelled := Quint.Set.union s.userCancelled (Quint.Set.ofList [c]) }) : Inv PODS t := by
  have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by subst ht; rfl)
  obtain ⟨links, ledger, serving, mis, intr⟩ := inv
  refine ⟨links.same (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl),
    ?_, ?_, by subst ht; exact mis, by subst ht; exact intr⟩
  · clear links serving mis intr
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
    subst ht
    constructor <;> (try simp only [ha]) <;> grind
  · subst ht; simp only [ha]; grind

/-- 迟到的请求少几条，什么也不影响。 -/
theorem Inv.lessLate {PODS} {s t : State_} (inv : Inv PODS s) {late : Set LateRequest} (h : ∀ m ∈ late, m ∈ s.late)
    (ht : t = { s with late := late }) : Inv PODS t := by
  have ha : ∀ c, agentOf t c = agentOf s c := agentOf_same (by subst ht; rfl)
  obtain ⟨links, ledger, serving, mis, intr⟩ := inv
  refine ⟨links.same (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl),
    ?_, by subst ht; exact serving, by subst ht; exact mis, by subst ht; exact intr⟩
  clear links serving mis intr
  obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := ledger
  subst ht
  constructor <;> (try simp only [ha]) <;> grind

theorem get_absent {κ ν : Type} [Ord κ] [Std.TransCmp (compare : κ → κ → Ordering)]
    [Std.LawfulEqCmp (compare : κ → κ → Ordering)] [Inhabited ν] {m : Map κ ν} {k : κ} (h : k ∉ m) :
    Map.get m k = default := by
  rw [Map.get, Std.ExtTreeMap.getD_eq_fallback h]

/-- 登记新连接：代次前进一格，旧连接随即都不是当前的。 -/
theorem Inv.connect {PODS} {s : State_} (inv : Inv PODS s) {p a : String} (hp : p ∈ PODS)
    (hw : mayWrite s p = true) (hcred : 0 < (registryOf s a).credential)
    (hheld : (hostOf s a).credential = (registryOf s a).credential) : Inv PODS (networkProtocol.connect s a p) := by
  obtain ⟨u, rel, h⟩ := inv.release a hp
  unfold networkProtocol.connect
  dsimp only
  rw [h]
  refine Inv.dispatch ?_ hp (by simpa [mayWrite, rel.superseded] using hw)
  refine (fun (key : ∀ t, t = _ → Inv PODS t) => key _ rfl) ?_
  intro t ht
  have shut : (hostOf s a).credential ∉ Map.get s.ended a := by
    rw [hheld]; exact fun hk => (inv.links.ended a _ hk).2.2 rfl
  have hs : ∀ q b, sessionOf t q b =
      if p = q ∧ a = b then { credential := (hostOf s a).credential, generation := (registryOf s a).generation + 1 }
      else sessionOf s q b := by
    intro q b; subst ht; simp only [sessionOf, rel.sessions, Map.get_put, Prod.mk.injEq]; grind
  have hho : ∀ b, hostOf t b = if a = b then
      { hostOf s a with pod := p, generation := (registryOf s a).generation + 1 } else hostOf s b := by
    intro b; subst ht; simp only [hostOf, Map.get_put]
  have hr : ∀ b, registryOf t b = if a = b then
      { registryOf s a with generation := (registryOf s a).generation + 1 } else registryOf s b := by
    intro b; subst ht; simp only [registryOf, Map.get_put]
  have he : t.ended = s.ended := by subst ht; exact rel.ended
  have htr : t.trespassed = s.trespassed := by
    subst ht; dsimp only; rw [if_neg (by simpa using shut)]
  have hsc : t.scenario = u.scenario := by subst ht; rfl
  have hrows : t.rows = u.rows := by subst ht; rfl
  have hcalls : t.calls = u.calls := by subst ht; rfl
  refine ⟨?_, rel.inv.ledger.same hrows hcalls (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl)
    (by subst ht; rfl) (by subst ht; rfl) (by subst ht; simp) hsc, ?_,
    by subst ht; exact rel.inv.misdirected, by subst ht; exact rel.inv.intruded⟩
  · obtain ⟨behind, hosts', fresh, issued, held, ended, alone, served, tres⟩ := inv.links
    clear ht h rel hsc hrows hcalls shut inv hw
    constructor
    case behind => intro q b; have := behind q b; rw [hs, hr]; grind
    case hosts => intro b; have := hosts' b; rw [hho, hr]; grind
    case fresh => intro q b; have := behind q b; have := fresh q b; rw [hs, hr]; grind
    case issued => intro b; have := issued b; rw [hr]; grind
    case held => intro b; have := held b; rw [hho]; grind
    case ended => intro b k hk; rw [he] at hk; have := ended b k hk; rw [hr]; grind
    case alone =>
      intro q r b
      have h1 := behind q b
      have h2 := behind r b
      have h3 := alone q r b
      rw [hs, hs]; grind
    case served =>
      intro b
      have h1 := served b
      have h2 := hosts' b
      rw [hho, hr, hs]; grind
    case trespassed => rw [htr]; exact tres
  · intro q hq c hc hop
    have h1 := rel.inv.serving q hq c (hrows ▸ hc)
    have h2 := rel.quiet c (hrows ▸ hc)
    have h3 : sessionOf u q (agentOf u c) = sessionOf s q (agentOf u c) := by simp only [sessionOf, rel.sessions]
    have h4 : callOf t q c = callOf u q c := by simp only [callOf, hcalls]
    rw [h4] at hop ⊢
    rw [agentOf_same hsc, hs]
    rw [h3] at h1
    grind

theorem Inv.drop {PODS} {s : State_} (inv : Inv PODS s) {p : String} (a : String) (k : Int) (hp : p ∈ PODS) :
    Inv PODS (dropCredential s p a k) := by
  unfold dropCredential; split
  · exact inv.disconnect a hp
  · exact inv

/-- 吊销：凭证作废，代次前进；从未派发的撤回，派发过的只标成“未知”。 -/
theorem Inv.revoke {PODS} {s : State_} (inv : Inv PODS s) {p : String} (a : String) (hp : p ∈ PODS) :
    Inv PODS (networkProtocol.revoke s p a) := by
  unfold networkProtocol.revoke
  dsimp only
  refine Inv.drop ?_ a _ hp
  refine inv.scrub (inv.links.renew (a := a) (n := 0) (Or.inl rfl) (hosts := s.hosts)
    (fun _ => Or.inl rfl) rfl rfl rfl rfl rfl) ?_ ?_ rfl rfl rfl rfl rfl rfl ?_ rfl rfl rfl rfl
  · intro c hc
    simp only [rowOf]
    rw [Map.get_mapBy _ (by simpa using hc)]
    split
    · exact Or.inl rfl
    · rename_i h
      simp only [Bool.or_eq_true, decide_eq_true_eq, Bool.not_eq_true', not_or, isUnsettled] at h
      split
      · rename_i h'
        refine Or.inr (Or.inr ⟨rfl, by simpa using h', ?_⟩)
        have := h.1
        simp at this ⊢; exact Or.inr this
      · rename_i h'
        refine Or.inr (Or.inl ⟨rfl, ?_⟩)
        have := h.2
        simp at this h'
        grind
  · intro c; simp
  · intro b hb; simp; exact Or.inl hb

/-- 重新配对：新凭证的编号从未用过，旧凭证从此作废。 -/
theorem Inv.pair {PODS} {s : State_} (inv : Inv PODS s) {p : String} (a : String) (hp : p ∈ PODS)
    (off : (hostOf s a).pod = "") (k : Int) :
    Inv PODS (dropCredential { endCredential s a ((registryOf s a).issued + 1) with
      hosts := Map.setBy s.hosts a fun host => { host with credential := (registryOf s a).issued + 1 } } p a k) := by
  have pos := (inv.links.issued a).1
  refine Inv.drop ?_ a _ hp
  refine inv.scrub (inv.links.renew (a := a) (n := (registryOf s a).issued + 1) (Or.inr ⟨rfl, off⟩)
    (hosts := Map.setBy s.hosts a fun host => { host with credential := (registryOf s a).issued + 1 })
    (fun b => ?_) rfl rfl rfl rfl rfl) (fun c _ => Or.inl rfl) (fun c => Iff.rfl) rfl rfl rfl rfl rfl rfl
    (fun b hb => hb) rfl rfl rfl rfl
  by_cases h : a = b
  · subst h; exact Or.inr ⟨rfl, by omega, by simp⟩
  · exact Or.inl (Map.get_setBy_of_ne _ h)

/-- 副本进程崩溃：它记着的连接与调用全部消失。 -/
theorem Inv.podCrash {PODS} {s t : State_} (inv : Inv PODS s) {p : String} {n : Int} (hp : p ∈ PODS)
    (ht : t = { (Quint.List.foldl s.mailbox s fun acc c => networkProtocol.abandon acc p c) with
      sessions := Map.mapBy (Map.keys s.sessions) fun at_ =>
        if at_.1 = p then NO_SESSION else Map.get s.sessions at_
      hosts := Map.mapBy (Map.keys s.hosts) fun a =>
        let host := Map.get s.hosts a
        if host.pod = p then { host with pod := "" } else host
      crashes := n }) : Inv PODS t := by
  have rel : ∀ a, Released PODS s p a (Quint.List.foldl s.mailbox s fun acc c => networkProtocol.abandon acc p c) :=
    fun a => released_fold inv hp (fun c hc => ⟨inv.ledger.listed c hc, hc⟩) (fun _ _ => Or.inl rfl)
      (fun c hc _ => Or.inl hc)
  generalize (Quint.List.foldl s.mailbox s fun acc c => networkProtocol.abandon acc p c) = u at rel ht
  have rel0 := rel ""
  have hho : ∀ b, hostOf t b = if (hostOf s b).pod = p then { hostOf s b with pod := "" } else hostOf s b := by
    intro b; subst ht; simp only [hostOf]
    by_cases hb : b ∈ s.hosts
    · rw [Map.get_mapBy _ (by simpa using hb)]
    · rw [get_absent (by simpa using hb), get_absent hb]
      split <;> rfl
  refine rel0.inv.unlink (hosts := _) (sessions := _) (n := n) (fun b => ?_) (fun q b => ?_) ht
  · have := hho b; subst ht; simp only [hostOf, rel0.hosts] at this ⊢; rw [this]; grind
  · by_cases h : q = p
    · subst h
      refine Or.inr ⟨?_, fun _ => (rel b).quiet, ?_⟩
      · by_cases hb : (q, b) ∈ s.sessions
        · rw [Map.get_mapBy _ (by simpa using hb)]; simp
        · rw [get_absent (by simpa using hb)]; rfl
      · have := hho b; subst ht; simp only [hostOf] at this ⊢; rw [this]; grind
    · refine Or.inl ?_
      simp only [sessionOf, rel0.sessions]
      by_cases hb : (q, b) ∈ s.sessions
      · rw [Map.get_mapBy _ (by simpa using hb)]; simp [h]
      · rw [get_absent (by simpa using hb), get_absent hb]

/-- 结算：只在认领仍归这条连接时才写账本。 -/
theorem Inv.settle {PODS} {s : State_} (inv : Inv PODS s) {p c : String} (hp : p ∈ PODS) (hc : c ∈ s.rows)
    (hw : mayWrite s p = true) (h : (callOf s p c).reply = "committed" ∨ (callOf s p c).reply = "expired") :
    Inv PODS (networkProtocol.settle s p c (callOf s p c).reply) := by
  have hl : (rowOf s c).status = "claimed" → c ∈ s.mailbox := by
    intro h; by_cases hm : c ∈ s.mailbox
    · exact hm
    · have := inv.ledger.unlisted c hc hm; simp [this] at h
  have told := inv.ledger.reply p hp c hc
  have left := inv.forget hp hc rfl
  unfold networkProtocol.settle
  dsimp only
  refine Inv.dispatch ?_ hp ?_
  · split
    · rename_i h'
      simp only [Bool.and_eq_true, decide_eq_true_eq] at h'
      have hw' : mayWrite { s with calls := Map.put s.calls (p, c) NO_CALL } p = true := by simpa [mayWrite] using hw
      refine left.restate hc (hl h'.1) (row := { NO_ROW with status := (callOf s p c).reply }) ?_ (by simp only [write, hw']; rfl)
      rcases h with h | h
      · exact Or.inr (Or.inr (Or.inl ⟨h, told.1 h⟩))
      · exact Or.inr (Or.inr (Or.inr ⟨h, told.2 (Or.inl h)⟩))
    · exact left
  · split
    · simp only [write]; split <;> simpa [mayWrite] using hw
    · simpa [mayWrite] using hw

theorem get_const {κ ν : Type} [Ord κ] [Std.TransCmp (compare : κ → κ → Ordering)]
    [Std.LawfulEqCmp (compare : κ → κ → Ordering)] [DecidableEq κ] [Inhabited ν] (S : Set κ) (v : ν) (k : κ) :
    Map.get (Map.mapBy S fun _ => v) k = v ∨ Map.get (Map.mapBy S fun _ => v) k = default := by
  by_cases h : k ∈ S
  · exact Or.inl (Map.get_mapBy _ h)
  · exact Or.inr (get_absent (by simpa using h))

/-- 一开始谁也没连上，什么也没派发。 -/
theorem Inv.initial {PODS SCENARIOS} (th : Theory PODS SCENARIOS) {chosen : Scenario} : Inv PODS (initialState chosen) := by
  have hs : ∀ p a, (sessionOf (initialState chosen) p a).generation = 0 := by
    intro p a; rcases get_const (Set.tuples2 PODS chosen.agents) NO_SESSION (p, a) with h | h <;>
      (simp only [sessionOf, initialState]; rw [h]; rfl)
  have hh : ∀ a, (hostOf (initialState chosen) a).generation = 0 ∧ (hostOf (initialState chosen) a).pod = "" := by
    intro a; rcases get_const chosen.agents (Host.mk 1 0 "") a with h | h <;>
      (simp only [hostOf, initialState]; rw [h]; exact ⟨rfl, rfl⟩)
  have hr : ∀ a, registryOf (initialState chosen) a = Registration.mk 1 0 1 ∨
      registryOf (initialState chosen) a = Registration.mk 0 0 0 := by
    intro a; exact get_const chosen.agents (Registration.mk 1 0 1) a
  have he : ∀ a k, k ∉ Map.get (initialState chosen).ended a := by
    intro a k; rcases get_const chosen.agents (Set.ofList [] : Set Int) a with h | h <;>
      (simp only [initialState]; rw [h])
    · simp
    · exact Std.ExtTreeSet.not_mem_empty
  have hc : ∀ p c, (callOf (initialState chosen) p c).op ≠ "none" → ¬ (p ∈ PODS ∧ c ∈ (initialState chosen).rows) := by
    intro p c h1 h2
    refine h1 ?_
    simp only [callOf, initialState] at h2 ⊢
    rw [Map.get_mapBy _ (by simpa using h2)]; rfl
  have hc' : ∀ p c, p ∈ PODS → c ∈ (initialState chosen).rows → callOf (initialState chosen) p c = NO_CALL := by
    intro p c h1 h2
    simp only [callOf, initialState] at h2 ⊢
    rw [Map.get_mapBy _ (by simpa using (⟨h1, by simpa using h2⟩ : _ ∧ _))]
  have hw : ∀ c, c ∈ (initialState chosen).rows → rowOf (initialState chosen) c = NO_ROW ∧
      receiptOf (initialState chosen) c = "none" := by
    intro c h
    simp only [rowOf, receiptOf, initialState] at h ⊢
    have h : c ∈ Map.keys chosen.commands := by simpa using h
    exact ⟨Map.get_mapBy _ h, Map.get_mapBy _ h⟩
  have hx : ∀ c, Map.get (initialState chosen).executions c = 0 := by
    intro c; rcases get_const (Map.keys chosen.commands) (0 : Int) c with h | h <;> exact h
  have hd : ∀ p c, (p, c) ∈ (initialState chosen).calls ↔ p ∈ PODS ∧ c ∈ (initialState chosen).rows := by
    simp [initialState]
  have hm : (initialState chosen).mailbox = [] := rfl
  have hl : ∀ m, m ∉ (initialState chosen).late := by simp [initialState]
  have ht : ∀ a, a ∉ (initialState chosen).trespassed := by simp [initialState]
  refine ⟨?_, ?_, fun p hp c hc1 h => absurd ⟨hp, hc1⟩ (hc p c h), by simp [initialState], by simp [initialState]⟩
  · generalize initialState chosen = s at *
    constructor
    case trespassed => exact ht
    case issued => intro a; have := hr a; grind
    case ended => intro a k h; exact absurd h (he a k)
    case hosts => intro a; have := hr a; have := hh a; grind
    case behind => intro p a; have := hr a; have := hs p a; grind
    all_goals grind
  · generalize initialState chosen = s at *
    constructor <;> grind [NO_ROW, NO_CALL]

theorem sent_call {PODS} {s : State_} {p c : String} (hp : p ∈ PODS) (h : (callOf s p c).op ≠ "none") :
    ¬ Untouched PODS s c := fun u => h (u.2.1 p hp)

theorem Inv.listed {PODS} {s : State_} (inv : Inv PODS s) {c : String} (hc : c ∈ s.rows)
    (h : (rowOf s c).status ≠ "absent") : c ∈ s.mailbox :=
  Classical.byContradiction fun hm => h (inv.ledger.unlisted c hc hm)

set_option maxHeartbeats 1000000 in
theorem reachable_inv : ∀ {PODS SCENARIOS} (th : Theory PODS SCENARIOS) s,
    (relationalTransitionSystem PODS SCENARIOS).reachable th s → Inv PODS s.s := by
  intro PODS SCENARIOS
  refine reachable_induction (fun _ s => Inv PODS s.s) (fun _ _ _ h => ?_) (fun _ s _ _ inv h => ?_)
  · cases h; exact Inv.initial ‹_›
  have keys : ∀ c, c ∈ Map.keys s.s.rows → c ∈ s.s.rows := by simp
  cases h
  case Submit p c hp hc h1 h2 h3 =>
    have next := inv.register (keys c hc) h3 (row := { status := "pending", claimedBy := 0, body := true }) rfl rfl
    unfold submit
    dsimp only
    split
    · rename_i h'
      simp only [Bool.and_eq_true] at h'
      exact next.call hp (by simp) (by simp) (by simpa [mayWrite] using h1)
        h'.1 rfl
    · exact next
  case Cancel p c hp hc h1 h2 =>
    exact (inv.cancel (keys c hc) h2 rfl rfl).dispatch hp (by simpa [mayWrite] using h1)
  case Connect a p ha hp h1 h2 h3 h4 => exact inv.connect hp h1 h3 h4
  case HostLosesConnection a ha h =>
    refine inv.unlink (hosts := _) (sessions := s.s.sessions) (n := s.s.crashes) (fun b => ?_) (fun _ _ => Or.inl rfl) rfl
    simp only [hostOf]; grind
  case PodNoticesClose p a hp ha h1 h => exact inv.close hp fun h' => h h'.2.1 h'.2.2
  case Recheck p hp h => exact inv.recheck hp _
  case PodCrash p hp _ _ _ _ _ => exact inv.podCrash hp rfl
  case HostCrash a ha h => exact inv.hostCrash a rfl
  case Upgrade p hp h =>
    obtain ⟨links, ledger, serving, mis, intr⟩ := inv
    exact ⟨links.same rfl rfl rfl rfl rfl, ledger.same rfl rfl rfl rfl rfl rfl rfl (fun _ h => h) rfl, serving, mis, intr⟩
  case HostHandles p c hp hc h h' =>
    obtain ⟨next, h1, h2, h3, h4, h5, h6⟩ := inv.handle (op := (callOf s.s p c).op) (keys c hc) (sent_call hp h)
    have same : callOf (networkProtocol.handle s.s c (callOf s.s p c).op).state p c = callOf s.s p c := by
      simp only [callOf, h3]
    refine next.recall hp (by rw [h4]; exact keys c hc) (by rw [same]; exact h) ?_ ?_ ?_ ?_ rfl
    · exact h
    · rw [same]
    · dsimp only; split
      · exact h1
      · simp
    · dsimp only; split
      · exact h2
      · simp
  case HostHandlesLate m hm =>
    have next := (inv.handle (op := m.op) (inv.ledger.late m hm) (fun u => u.2.2 m hm rfl)).1
    exact next.lessLate (by simp; grind) rfl
  case GatewayReceives p c hp hc h =>
    have hc := keys c hc
    have h : (callOf s.s p c).reply = "committed" ∨ (callOf s.s p c).reply = "expired" ∨
      (callOf s.s p c).reply = "closed" := by simpa using h
    split
    · exact inv.forget hp hc rfl
    · rename_i hw
      have hw : mayWrite s.s p = true := by simpa using hw
      split
      · rename_i h'
        exact inv.settle hp hc hw (by grind)
      · split
        · have := inv.ledger.silent p hp c hc
          refine inv.recall (call := { callOf s.s p c with op := "reconcile", reply := "" }) hp hc ?_ ?_ rfl ?_ ?_ rfl <;> grind
        · exact (inv.forget hp hc rfl).dispatch hp (by simpa [mayWrite] using hw)
  case Revoke p a hp ha _ _ _ => exact inv.revoke a hp
  case Pair p a hp ha _ _ h => exact inv.pair a hp h _

theorem executesAtMostOnce_holds : holds% executesAtMostOnce := by
  intro _ _ th s h
  have inv := (reachable_inv th s h).ledger.executions
  have : ∀ c ∈ s.s.executions, Map.get s.s.executions c ≤ 1 := fun c _ => (inv c).1
  simp [executesAtMostOnce]
  exact this

theorem settledOutcomeIsTrue_holds : holds% settledOutcomeIsTrue := by
  intro PODS _ th s h
  have inv := (reachable_inv th s h).ledger
  have : ∀ c ∈ s.s.rows, ((rowOf s.s c).status = "committed" → receiptOf s.s c = "committed") ∧
      ((rowOf s.s c).status = "expired" ∨ (rowOf s.s c).status = "cancelled" → ¬ receiptOf s.s c = "committed") := by
    intro c hc
    have := inv.committed c hc; have := inv.closed c hc; have := inv.untouched c hc
    grind
  simp [settledOutcomeIsTrue]
  exact this

theorem onlyCurrentConnectionClaims_holds : holds% onlyCurrentConnectionClaims := by
  intro _ _ th s h
  have := (reachable_inv th s h).misdirected
  simp only [onlyCurrentConnectionClaims]
  exact Std.ExtTreeSet.ext_mem fun k => ⟨fun h => absurd h (this k), fun h => by simp at h⟩

theorem supersededNeverWrites_holds : holds% supersededNeverWrites := by
  intro _ _ th s h
  have := (reachable_inv th s h).intruded
  simp only [supersededNeverWrites]
  exact Std.ExtTreeSet.ext_mem fun k => ⟨fun h => absurd h (this k), fun h => by simp at h⟩

theorem revocationIsContained_holds : holds% revocationIsContained := by
  intro _ _ th s h
  have : ∀ c ∈ s.s.rows, (rowOf s.s c).status = "cancelled" →
    c ∈ s.s.userCancelled ∨ agentOf s.s c ∈ s.s.everRevoked := (reachable_inv th s h).ledger.cancelled
  simp [revocationIsContained]
  exact this

theorem endedCredentialIsShutOut_holds : holds% endedCredentialIsShutOut := by
  intro PODS _ th s h
  have inv := (reachable_inv th s h).links
  have : ∀ a ∈ s.s.registry, ((registryOf s.s a).credential ∉ Map.get s.s.ended a ∧ a ∉ s.s.trespassed) ∧
      ∀ p ∈ PODS, isCurrent s.s a (sessionOf s.s p a).generation = true →
        (sessionOf s.s p a).credential ∉ Map.get s.s.ended a := by
    intro a _
    have shut : (registryOf s.s a).credential ∉ Map.get s.s.ended a := fun h => (inv.ended a _ h).2.2 rfl
    refine ⟨⟨shut, inv.trespassed a⟩, fun p _ hcur => ?_⟩
    have := (isCurrent_iff _ _ _).mp hcur
    rw [inv.fresh p a this.1 this.2.symm]; exact shut
  simp only [endedCredentialIsShutOut]
  intro a ha
  exact this a (Map.mem_keys a _ |>.mp ha)

theorem liveConnectionIsServed_holds : holds% liveConnectionIsServed := by
  intro PODS _ th s h
  have inv := (reachable_inv th s h).links
  have : ∀ a ∈ s.s.hosts, (hostOf s.s a).pod ≠ "" → (hostOf s.s a).credential = (registryOf s.s a).credential →
      isCurrent s.s a (hostOf s.s a).generation = true ∧
        (sessionOf s.s (hostOf s.s a).pod a).generation = (hostOf s.s a).generation := by
    intro a _ h1 h2
    have := inv.served a h1 h2
    exact ⟨(isCurrent_iff _ _ _).mpr ⟨this.1, this.2.1⟩, this.2.2⟩
  simp only [liveConnectionIsServed]
  intro a ha h1
  exact this a (Map.mem_keys a _ |>.mp ha) h1.1 h1.2

theorem claimIsExclusive_holds : holds% claimIsExclusive := by
  intro PODS _ th s h
  have inv := reachable_inv th s h
  have one : ∀ (f : String → Bool), (∀ p ∈ PODS, ∀ q ∈ PODS, f p = true → f q = true → p = q) →
      Set.size (Set.filter PODS f) ≤ 1 := by
    intro f hf
    by_cases hp : ∃ p ∈ PODS, f p = true
    · obtain ⟨p, hp, hfp⟩ := hp
      have := Set.size_le_of_subseteq (s := Set.filter PODS f) (t := Set.ofList [p]) (by
        intro q hq; simp at hq ⊢; exact (hf p hp q hq.1 hfp hq.2).symm)
      rw [Set.size_ofList (by simp)] at this; simpa using this
    · have := Set.size_le_of_subseteq (s := Set.filter PODS f) (t := Set.ofList []) (by
        intro q hq; simp at hq; exact absurd ⟨q, hq⟩ hp)
      rw [Set.size_ofList (by simp)] at this; simp at this; omega
  have : ∀ c ∈ s.s.rows, Set.size (Set.filter PODS fun p => decide ((callOf s.s p c).op ≠ "none") &&
      decide ((rowOf s.s c).status = "claimed") &&
      decide ((callOf s.s p c).generation = (rowOf s.s c).claimedBy)) ≤ 1 := by
    intro c hc
    refine one _ fun p hp q hq h1 h2 => ?_
    simp only [Bool.and_eq_true, decide_eq_true_eq] at h1 h2
    have g1 := inv.serving p hp c hc h1.1.1
    have g2 := inv.serving q hq c hc h2.1.1
    exact inv.links.alone p q (agentOf s.s c) (by omega) (by omega)
  simp only [claimIsExclusive]
  intro c hc
  exact this c (Map.mem_keys c _ |>.mp hc)
