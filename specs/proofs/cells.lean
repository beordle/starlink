import Quint

/-! `specs/cells.qnt` 的四条安全性质对任意 `COMMANDS`（任意多客户端与指令）、任意多步都成立。

采用两层归纳不变量 + 组合引理（`setRow`/`setCopy` 分步保持）+ 动作分流：
1. `CoreInv`：两个 Cell、副本、客户端与请求集合的域/代次/提交/双 Cell 互斥不变量
   （直接推出 `acceptedIsNotLost`）；
2. `ExecInv`：在 `CoreInv` 之上刻画执行次数、回执、待确认、撤回与无 `reconfirm` 派发的互斥关系
   （推出 `runsAtMostOnce`、`withdrawnStaysWithdrawn` 与 `settledOutcomeIsTrue`）。 -/

quint_module "../cells.qnt" (main := cellsProtocol)
  (invariants := [runsAtMostOnce, withdrawnStaysWithdrawn, acceptedIsNotLost, settledOutcomeIsTrue])

#gen_steps

open Quint

abbrev rowAt (s : State_) (cell : String) (c : String) : Row :=
  Map.get (Map.get s.cells cell).rows c

abbrev copyAt (COMMANDS : Std.ExtTreeMap String String compare) (s : State_) (c : String) : Copy :=
  Map.get (Map.get s.clients (Map.get COMMANDS c)).copies c

structure CoreInv (COMMANDS : Std.ExtTreeMap String String compare) (s : State_) : Prop where
  cells_dom : ∀ cell, cell ∈ s.cells ↔ cell = "a" ∨ cell = "b"
  owner_valid : s.owner = "a" ∨ s.owner = "b"
  a_epoch : (Map.get s.cells "a").epoch = 1
  a_writable_when_a : s.owner = "a" → (Map.get s.cells "a").writable = true
  b_epoch_a : s.owner = "a" → (Map.get s.cells "b").epoch = 0 ∧ (Map.get s.cells "b").writable = false
  b_epoch_b : s.owner = "b" → (Map.get s.cells "b").epoch = 2 ∧ (Map.get s.cells "b").writable = true
  a_rows_dom : ∀ c, c ∈ (Map.get s.cells "a").rows ↔ c ∈ COMMANDS
  b_rows_dom : ∀ c, c ∈ (Map.get s.cells "b").rows ↔ c ∈ COMMANDS
  replica_dom : ∀ c, c ∈ s.replica ↔ c ∈ COMMANDS
  runs_dom : ∀ c, c ∈ s.runs ↔ c ∈ COMMANDS
  clients_dom : ∀ cl, cl ∈ s.clients ↔ ∃ c ∈ COMMANDS, Map.get COMMANDS c = cl
  client_copies_dom : ∀ cl ∈ s.clients, ∀ c, c ∈ (Map.get s.clients cl).copies ↔ c ∈ COMMANDS
  client_seen_bound : ∀ cl ∈ s.clients,
    0 ≤ (Map.get s.clients cl).seen ∧
    (s.owner = "a" → (Map.get s.clients cl).seen ≤ 1) ∧
    (Map.get s.clients cl).seen ≤ 2
  client_cell_valid : ∀ cl ∈ s.clients,
    (Map.get s.clients cl).cell = "" ∨
    ((Map.get s.clients cl).cell = "a" ∧ (Map.get s.clients cl).seen = 1) ∨
    ((Map.get s.clients cl).cell = "b" ∧ s.owner = "b" ∧ (Map.get s.clients cl).seen = 2)
  b_absent_when_a : s.owner = "a" → ∀ c ∈ COMMANDS, (rowAt s "b" c).status = "absent"
  copy_epoch_bound : ∀ c ∈ COMMANDS,
    let cp := copyAt COMMANDS s c
    (cp.status = "none" → cp.epoch = 0) ∧
    (cp.status ≠ "none" → 1 ≤ cp.epoch ∧ cp.epoch ≤ (Map.get s.clients (Map.get COMMANDS c)).seen) ∧
    (cp.epoch = 2 → s.owner = "b")
  row_a_implies_submitted : ∀ c ∈ COMMANDS,
    (rowAt s "a" c).status ≠ "absent" → (copyAt COMMANDS s c).status ≠ "none"
  row_b_implies_submitted : ∀ c ∈ COMMANDS,
    (rowAt s "b" c).status ≠ "absent" → (copyAt COMMANDS s c).status ≠ "none"
  replica_from_a : ∀ c ∈ COMMANDS,
    (Map.get s.replica c).status ≠ "absent" → (rowAt s "a" c).status ≠ "absent"
  submitted_in_a : ∀ c ∈ COMMANDS,
    (copyAt COMMANDS s c).status ≠ "none" ∧ (copyAt COMMANDS s c).epoch = 1 →
      (rowAt s "a" c).status ≠ "absent"
  submitted_in_b : ∀ c ∈ COMMANDS,
    (copyAt COMMANDS s c).status ≠ "none" ∧ (copyAt COMMANDS s c).epoch = 2 →
      (rowAt s "b" c).status ≠ "absent"
  /-- Cell b 中只要存在未决且无需二次确认的行，必来自无损切换（a 已只读）或直接提交到 b（a 恒为 absent）。 -/
  b_noreconfirm_blocks_a : ∀ c ∈ COMMANDS,
    isUnsettled (rowAt s "b" c) = true ∧ (rowAt s "b" c).reconfirm = false →
      (Map.get s.cells "a").writable = false ∨ (rowAt s "a" c).status = "absent"
  req_valid : ∀ m ∈ s.requests,
    m.cmd ∈ COMMANDS ∧
    ((m.cell = "a" ∧ m.epoch = 1) ∨ (m.cell = "b" ∧ m.epoch = 2 ∧ s.owner = "b"))
  held_dom : ∀ c ∈ s.held, c ∈ COMMANDS

private theorem CoreInv.setRow_nonabsent {COMMANDS s cell c r}
    (inv : CoreInv COMMANDS s) (hcell : cell = "a" ∨ cell = "b") (hc : c ∈ COMMANDS)
    (hnew : r.status ≠ "absent")
    (hb_owner : cell = "b" → s.owner = "b")
    (hsub : (copyAt COMMANDS s c).status ≠ "none")
    (hbnr : isUnsettled (rowAt (setRow s cell c r) "b" c) = true ∧
            (rowAt (setRow s cell c r) "b" c).reconfirm = false →
            (Map.get s.cells "a").writable = false ∨ (rowAt (setRow s cell c r) "a" c).status = "absent") :
    CoreInv COMMANDS (setRow s cell c r) := by
  have hcd := inv.cells_dom
  refine {
    cells_dom := by grind [setRow]
    owner_valid := inv.owner_valid
    a_epoch := by have := inv.a_epoch; grind [setRow]
    a_writable_when_a := by intro ha; have := inv.a_writable_when_a ha; grind [setRow]
    b_epoch_a := by have := inv.b_epoch_a; grind [setRow]
    b_epoch_b := by have := inv.b_epoch_b; grind [setRow]
    a_rows_dom := by have := inv.a_rows_dom; grind [setRow]
    b_rows_dom := by have := inv.b_rows_dom; grind [setRow]
    replica_dom := inv.replica_dom
    runs_dom := inv.runs_dom
    clients_dom := inv.clients_dom
    client_copies_dom := inv.client_copies_dom
    client_seen_bound := inv.client_seen_bound
    client_cell_valid := inv.client_cell_valid
    b_absent_when_a := by intro ha x hx; have := inv.b_absent_when_a ha x hx; grind [setRow]
    copy_epoch_bound := inv.copy_epoch_bound
    row_a_implies_submitted := fun x hx => by have := inv.row_a_implies_submitted x hx; grind [setRow]
    row_b_implies_submitted := fun x hx => by have := inv.row_b_implies_submitted x hx; grind [setRow]
    replica_from_a := fun x hx => by have := inv.replica_from_a x hx; grind [setRow]
    submitted_in_a := fun x hx => by have := inv.submitted_in_a x hx; grind [setRow]
    submitted_in_b := fun x hx => by have := inv.submitted_in_b x hx; grind [setRow]
    b_noreconfirm_blocks_a := fun x hx => by
      by_cases hxc : x = c
      · subst hxc; intro h; have := hbnr h; grind [setRow]
      · have := inv.b_noreconfirm_blocks_a x hx; grind [setRow]
    req_valid := inv.req_valid
    held_dom := inv.held_dom
  }

private theorem CoreInv.setCopy_nonnone {COMMANDS s c cp}
    (inv : CoreInv COMMANDS s) (hc : c ∈ COMMANDS)
    (hne : cp.status ≠ "none")
    (hge : 1 ≤ cp.epoch)
    (hle : cp.epoch ≤ (Map.get s.clients (Map.get COMMANDS c)).seen)
    (h2b : cp.epoch = 2 → s.owner = "b")
    (ha : cp.epoch = 1 → (rowAt s "a" c).status ≠ "absent")
    (hb : cp.epoch = 2 → (rowAt s "b" c).status ≠ "absent") :
    CoreInv COMMANDS (setCopy s (Map.get COMMANDS c) c cp) := by
  have hcl : Map.get COMMANDS c ∈ s.clients := (inv.clients_dom _).mpr ⟨c, hc, rfl⟩
  refine {
    cells_dom := inv.cells_dom
    owner_valid := inv.owner_valid
    a_epoch := inv.a_epoch
    a_writable_when_a := inv.a_writable_when_a
    b_epoch_a := inv.b_epoch_a
    b_epoch_b := inv.b_epoch_b
    a_rows_dom := inv.a_rows_dom
    b_rows_dom := inv.b_rows_dom
    replica_dom := inv.replica_dom
    runs_dom := inv.runs_dom
    clients_dom := by have := inv.clients_dom; grind [setCopy]
    client_copies_dom := fun cl hcl' x => by
      have h1 : cl ∈ s.clients := by have := inv.clients_dom; grind [setCopy]
      have := inv.client_copies_dom cl h1 x
      grind [setCopy]
    client_seen_bound := fun cl hcl' => by
      have h1 : cl ∈ s.clients := by have := inv.clients_dom; grind [setCopy]
      have := inv.client_seen_bound cl h1
      grind [setCopy]
    client_cell_valid := fun cl hcl' => by
      have h1 : cl ∈ s.clients := by have := inv.clients_dom; grind [setCopy]
      have := inv.client_cell_valid cl h1
      grind [setCopy]
    b_absent_when_a := inv.b_absent_when_a
    copy_epoch_bound := fun x hx => by
      have := inv.copy_epoch_bound x hx
      by_cases hxc : x = c <;> grind [setCopy]
    row_a_implies_submitted := fun x hx => by
      have := inv.row_a_implies_submitted x hx
      by_cases hxc : x = c <;> grind [setCopy]
    row_b_implies_submitted := fun x hx => by
      have := inv.row_b_implies_submitted x hx
      by_cases hxc : x = c <;> grind [setCopy]
    replica_from_a := inv.replica_from_a
    submitted_in_a := fun x hx => by
      have := inv.submitted_in_a x hx
      by_cases hxc : x = c <;> grind [setCopy]
    submitted_in_b := fun x hx => by
      have := inv.submitted_in_b x hx
      by_cases hxc : x = c <;> grind [setCopy]
    b_noreconfirm_blocks_a := inv.b_noreconfirm_blocks_a
    req_valid := inv.req_valid
    held_dom := inv.held_dom
  }

private theorem CoreInv.setRow_then_setCopy {COMMANDS s cell c r cp}
    (inv : CoreInv COMMANDS s) (hcell : cell = "a" ∨ cell = "b") (hc : c ∈ COMMANDS)
    (hnew : r.status ≠ "absent")
    (hb_owner : cell = "b" → s.owner = "b")
    (hne : cp.status ≠ "none")
    (hge : 1 ≤ cp.epoch)
    (hle : cp.epoch ≤ (Map.get s.clients (Map.get COMMANDS c)).seen)
    (h2b : cp.epoch = 2 → s.owner = "b")
    (ha : cp.epoch = 1 → cell = "a" ∨ (rowAt s "a" c).status ≠ "absent")
    (hb : cp.epoch = 2 → cell = "b" ∨ (rowAt s "b" c).status ≠ "absent")
    (hbnr : isUnsettled (rowAt (setRow s cell c r) "b" c) = true ∧
            (rowAt (setRow s cell c r) "b" c).reconfirm = false →
            (Map.get s.cells "a").writable = false ∨ (rowAt (setRow s cell c r) "a" c).status = "absent") :
    CoreInv COMMANDS (setCopy (setRow s cell c r) (Map.get COMMANDS c) c cp) := by
  have hcl : Map.get COMMANDS c ∈ s.clients := (inv.clients_dom _).mpr ⟨c, hc, rfl⟩
  have hcd := inv.cells_dom
  refine {
    cells_dom := by grind [setRow, setCopy]
    owner_valid := inv.owner_valid
    a_epoch := by have := inv.a_epoch; grind [setRow, setCopy]
    a_writable_when_a := by intro ha'; have := inv.a_writable_when_a ha'; grind [setRow, setCopy]
    b_epoch_a := by have := inv.b_epoch_a; grind [setRow, setCopy]
    b_epoch_b := by have := inv.b_epoch_b; grind [setRow, setCopy]
    a_rows_dom := by have := inv.a_rows_dom; grind [setRow, setCopy]
    b_rows_dom := by have := inv.b_rows_dom; grind [setRow, setCopy]
    replica_dom := inv.replica_dom
    runs_dom := inv.runs_dom
    clients_dom := by have := inv.clients_dom; grind [setRow, setCopy]
    client_copies_dom := fun cl hcl' x => by
      have h1 : cl ∈ s.clients := by have := inv.clients_dom; grind [setRow, setCopy]
      have := inv.client_copies_dom cl h1 x
      grind [setRow, setCopy]
    client_seen_bound := fun cl hcl' => by
      have h1 : cl ∈ s.clients := by have := inv.clients_dom; grind [setRow, setCopy]
      have := inv.client_seen_bound cl h1
      grind [setRow, setCopy]
    client_cell_valid := fun cl hcl' => by
      have h1 : cl ∈ s.clients := by have := inv.clients_dom; grind [setRow, setCopy]
      have := inv.client_cell_valid cl h1
      grind [setRow, setCopy]
    b_absent_when_a := fun ha' x hx => by
      have := inv.b_absent_when_a ha' x hx
      grind [setRow, setCopy]
    copy_epoch_bound := fun x hx => by
      have := inv.copy_epoch_bound x hx
      by_cases hxc : x = c <;> grind [setRow, setCopy]
    row_a_implies_submitted := fun x hx => by
      have := inv.row_a_implies_submitted x hx
      by_cases hxc : x = c <;> grind [setRow, setCopy]
    row_b_implies_submitted := fun x hx => by
      have := inv.row_b_implies_submitted x hx
      by_cases hxc : x = c <;> grind [setRow, setCopy]
    replica_from_a := fun x hx => by
      have := inv.replica_from_a x hx
      grind [setRow, setCopy]
    submitted_in_a := fun x hx => by
      have := inv.submitted_in_a x hx
      by_cases hxc : x = c <;> grind [setRow, setCopy]
    submitted_in_b := fun x hx => by
      have := inv.submitted_in_b x hx
      by_cases hxc : x = c <;> grind [setRow, setCopy]
    b_noreconfirm_blocks_a := fun x hx => by
      by_cases hxc : x = c
      · subst hxc; intro h; have := hbnr (by simpa [setCopy] using h); grind [setRow, setCopy]
      · have := inv.b_noreconfirm_blocks_a x hx; grind [setRow, setCopy]
    req_valid := inv.req_valid
    held_dom := inv.held_dom
  }

theorem CoreInv.initial {COMMANDS} {th : Theory COMMANDS} {s : State (FieldAbstractType COMMANDS)}
    (h : Initial th s) : CoreInv COMMANDS s.s := by
  cases h
  constructor <;> simp only [Map.ofList, Map.empty, List.foldl] <;> grind [ABSENT, isUnsettled, CLIENTS]

set_option maxHeartbeats 1500000 in
theorem CoreInv.step {COMMANDS} {th : Theory COMMANDS} {s s' : State (FieldAbstractType COMMANDS)}
    (inv : CoreInv COMMANDS s.s) (h : Step th s s') :
    CoreInv COMMANDS s'.s := by
  cases h with
  | ClientConnects =>
    rename_i cl cell hcl hcell hpos hge hne
    have hcl_in : cl ∈ s.s.clients := (inv.clients_dom cl).mpr (by simpa [CLIENTS] using hcl)
    have hcell_ab : cell = "a" ∨ cell = "b" := (inv.cells_dom cell).mp (by simpa using hcell)
    have hseen := inv.client_seen_bound
    have hcv := inv.client_cell_valid
    have hce := inv.copy_epoch_bound
    have hae := inv.a_epoch
    have hba := inv.b_epoch_a
    have hbb := inv.b_epoch_b
    have hown := inv.owner_valid
    have hcldom := inv.clients_dom
    have hccdom := inv.client_copies_dom
    refine {
      cells_dom := inv.cells_dom
      owner_valid := inv.owner_valid
      a_epoch := inv.a_epoch
      a_writable_when_a := inv.a_writable_when_a
      b_epoch_a := inv.b_epoch_a
      b_epoch_b := inv.b_epoch_b
      a_rows_dom := inv.a_rows_dom
      b_rows_dom := inv.b_rows_dom
      replica_dom := inv.replica_dom
      runs_dom := inv.runs_dom
      clients_dom := by grind
      client_copies_dom := by grind
      client_seen_bound := by grind
      client_cell_valid := by grind
      b_absent_when_a := inv.b_absent_when_a
      copy_epoch_bound := by grind
      row_a_implies_submitted := by have := inv.row_a_implies_submitted; grind
      row_b_implies_submitted := by have := inv.row_b_implies_submitted; grind
      replica_from_a := inv.replica_from_a
      submitted_in_a := by have := inv.submitted_in_a; grind
      submitted_in_b := by have := inv.submitted_in_b; grind
      b_noreconfirm_blocks_a := inv.b_noreconfirm_blocks_a
      req_valid := inv.req_valid
      held_dom := inv.held_dom
    }
  | ClientDisconnects =>
    rename_i cl hcl hne
    have hcl_in : cl ∈ s.s.clients := (inv.clients_dom cl).mpr (by simpa [CLIENTS] using hcl)
    have hcldom := inv.clients_dom
    have hccdom := inv.client_copies_dom
    have hseen := inv.client_seen_bound
    have hcv := inv.client_cell_valid
    have hce := inv.copy_epoch_bound
    refine {
      cells_dom := inv.cells_dom
      owner_valid := inv.owner_valid
      a_epoch := inv.a_epoch
      a_writable_when_a := inv.a_writable_when_a
      b_epoch_a := inv.b_epoch_a
      b_epoch_b := inv.b_epoch_b
      a_rows_dom := inv.a_rows_dom
      b_rows_dom := inv.b_rows_dom
      replica_dom := inv.replica_dom
      runs_dom := inv.runs_dom
      clients_dom := by grind
      client_copies_dom := by grind
      client_seen_bound := by grind
      client_cell_valid := by grind
      b_absent_when_a := inv.b_absent_when_a
      copy_epoch_bound := by grind
      row_a_implies_submitted := by have := inv.row_a_implies_submitted; grind
      row_b_implies_submitted := by have := inv.row_b_implies_submitted; grind
      replica_from_a := inv.replica_from_a
      submitted_in_a := by have := inv.submitted_in_a; grind
      submitted_in_b := by have := inv.submitted_in_b; grind
      b_noreconfirm_blocks_a := inv.b_noreconfirm_blocks_a
      req_valid := inv.req_valid
      held_dom := inv.held_dom
    }
  | Submit =>
    rename_i c hck ans hans hne hwr hcp
    have hc : c ∈ COMMANDS := by simpa using hck
    have hcl : Map.get COMMANDS c ∈ s.s.clients := (inv.clients_dom _).mpr ⟨c, hc, rfl⟩
    have hcv := inv.client_cell_valid (Map.get COMMANDS c) hcl
    have hseen := inv.client_seen_bound (Map.get COMMANDS c) hcl
    have hcell : (Map.get s.s.clients (Map.get COMMANDS c)).cell = "a" ∨
        (Map.get s.s.clients (Map.get COMMANDS c)).cell = "b" := by grind
    have hge1 : 1 ≤ (Map.get s.s.clients (Map.get COMMANDS c)).seen := by grind
    have h2b : (Map.get s.s.clients (Map.get COMMANDS c)).seen = 2 → s.s.owner = "b" := by grind
    have hcell_a : (Map.get s.s.clients (Map.get COMMANDS c)).seen = 1 →
        (Map.get s.s.clients (Map.get COMMANDS c)).cell = "a" := by grind
    have hcell_b : (Map.get s.s.clients (Map.get COMMANDS c)).seen = 2 →
        (Map.get s.s.clients (Map.get COMMANDS c)).cell = "b" := by grind
    have hbo : (Map.get s.s.clients (Map.get COMMANDS c)).cell = "b" → s.s.owner = "b" := by grind
    have hstne : (if ans = true then "accepted" else "sent") ≠ "none" := by cases ans <;> decide
    dsimp only
    split
    · rename_i habs
      have hcp_none : (copyAt COMMANDS s.s c).status = "none" := by
        rcases hcp with h0 | ⟨hs, he⟩
        · exact h0
        · exfalso
          rcases hcv with heq | ⟨ha, h1⟩ | ⟨hb, _, h2⟩
          · exact hne heq
          · rw [ha] at habs
            exact inv.submitted_in_a c hc ⟨by rw [hs]; decide, by dsimp [copyAt]; omega⟩
              (by simpa [rowOf] using habs)
          · rw [hb] at habs
            exact inv.submitted_in_b c hc ⟨by rw [hs]; decide, by dsimp [copyAt]; omega⟩
              (by simpa [rowOf] using habs)
      have ha_abs : (rowAt s.s "a" c).status = "absent" := by
        by_contra hna; exact inv.row_a_implies_submitted c hc hna hcp_none
      have hb_abs : (rowAt s.s "b" c).status = "absent" := by
        by_contra hnb; exact inv.row_b_implies_submitted c hc hnb hcp_none
      refine inv.setRow_then_setCopy hcell hc (by simp [ABSENT]) hbo hstne hge1 (Int.le_refl _) h2b
        (fun h1 => Or.inl (hcell_a h1))
        (fun h2 => Or.inl (hcell_b h2))
        ?_
      intro hbn
      have hcd := inv.cells_dom
      have har := inv.a_rows_dom
      have hbr := inv.b_rows_dom
      grind [ABSENT, setRow, isUnsettled]
    · rename_i hnabs
      exact inv.setCopy_nonnone hc hstne hge1 (Int.le_refl _) h2b
        (fun h1 => by rw [hcell_a h1] at hnabs; simpa [rowOf] using hnabs)
        (fun h2 => by rw [hcell_b h2] at hnabs; simpa [rowOf] using hnabs)
  | Reconcile =>
    rename_i c hck hne hwr hcp1 hcp2
    have hc : c ∈ COMMANDS := by simpa using hck
    have hcl : Map.get COMMANDS c ∈ s.s.clients := (inv.clients_dom _).mpr ⟨c, hc, rfl⟩
    have hcv := inv.client_cell_valid (Map.get COMMANDS c) hcl
    have hseen := inv.client_seen_bound (Map.get COMMANDS c) hcl
    have hcell : (Map.get s.s.clients (Map.get COMMANDS c)).cell = "a" ∨
        (Map.get s.s.clients (Map.get COMMANDS c)).cell = "b" := by grind
    have hge1 : 1 ≤ (Map.get s.s.clients (Map.get COMMANDS c)).seen := by grind
    have h2b : (Map.get s.s.clients (Map.get COMMANDS c)).seen = 2 → s.s.owner = "b" := by grind
    have hcell_a : (Map.get s.s.clients (Map.get COMMANDS c)).seen = 1 →
        (Map.get s.s.clients (Map.get COMMANDS c)).cell = "a" := by grind
    have hcell_b : (Map.get s.s.clients (Map.get COMMANDS c)).seen = 2 →
        (Map.get s.s.clients (Map.get COMMANDS c)).cell = "b" := by grind
    have hbo : (Map.get s.s.clients (Map.get COMMANDS c)).cell = "b" → s.s.owner = "b" := by grind
    dsimp only
    split
    · rename_i habs
      refine inv.setRow_then_setCopy hcell hc (by simp) hbo (by simp) hge1 (Int.le_refl _) h2b
        (fun h1 => Or.inl (hcell_a h1))
        (fun h2 => Or.inl (hcell_b h2))
        ?_
      intro hbn
      have hce := inv.copy_epoch_bound c hc
      have hcb : (Map.get s.s.clients (Map.get COMMANDS c)).cell = "b" := by
        rcases hcv with heq | ⟨ha, h1⟩ | ⟨hb, _, _⟩
        · exact absurd heq hne
        · exfalso
          have hne0 : (copyAt COMMANDS s.s c).status ≠ "none" := by
            intro h0; rw [h0] at hcp1; simp at hcp1
          have hge := (hce.2.1 hne0).1
          dsimp [copyAt] at hge
          omega
        · exact hb
      have hcd := inv.cells_dom
      have hbr := inv.b_rows_dom
      rw [hcb] at hbn
      grind [setRow]
    · rename_i hnabs
      exact inv.setCopy_nonnone hc (by simp) hge1 (Int.le_refl _) h2b
        (fun h1 => by rw [hcell_a h1] at hnabs; simpa [rowOf] using hnabs)
        (fun h2 => by rw [hcell_b h2] at hnabs; simpa [rowOf] using hnabs)
  | LearnOutcome =>
    rename_i c hck hne hacc heq hset
    have hc : c ∈ COMMANDS := by simpa using hck
    have hcl : Map.get COMMANDS c ∈ s.s.clients := (inv.clients_dom _).mpr ⟨c, hc, rfl⟩
    have hcv := inv.client_cell_valid (Map.get COMMANDS c) hcl
    have hge1 : 1 ≤ (Map.get s.s.clients (Map.get COMMANDS c)).seen := by grind
    have h2b : (Map.get s.s.clients (Map.get COMMANDS c)).seen = 2 → s.s.owner = "b" := by grind
    exact inv.setCopy_nonnone hc (by simp) hge1 (Int.le_refl _) h2b
      (fun h1 => inv.submitted_in_a c hc ⟨by dsimp [copyAt]; rw [hacc]; decide, by dsimp [copyAt]; rw [heq]; exact h1⟩)
      (fun h2 => inv.submitted_in_b c hc ⟨by dsimp [copyAt]; rw [hacc]; decide, by dsimp [copyAt]; rw [heq]; exact h2⟩)
  | Withdraw =>
    rename_i cl c hcl hck hne hwr hcw
    have hc : c ∈ COMMANDS := by simpa using hck
    have hcl_in : cl ∈ s.s.clients := (inv.clients_dom cl).mpr (by simpa [CLIENTS] using hcl)
    have hcv := inv.client_cell_valid cl hcl_in
    have hcell : (Map.get s.s.clients cl).cell = "a" ∨ (Map.get s.s.clients cl).cell = "b" := by grind
    have hsub : (copyAt COMMANDS s.s c).status ≠ "none" := by
      rcases hcell with ha | hb
      · exact inv.row_a_implies_submitted c hc (by rw [ha] at hcw; grind [canWithdraw, rowOf])
      · exact inv.row_b_implies_submitted c hc (by rw [hb] at hcw; grind [canWithdraw, rowOf])
    have hbo : (Map.get s.s.clients cl).cell = "b" → s.s.owner = "b" := by grind
    have hbnr : isUnsettled (rowAt (setRow s.s (Map.get s.s.clients cl).cell c { reconfirm := ABSENT.reconfirm, status := "cancelled" }) "b" c) = true ∧
        (rowAt (setRow s.s (Map.get s.s.clients cl).cell c { reconfirm := ABSENT.reconfirm, status := "cancelled" }) "b" c).reconfirm = false →
        (Map.get s.s.cells "a").writable = false ∨
        (rowAt (setRow s.s (Map.get s.s.clients cl).cell c { reconfirm := ABSENT.reconfirm, status := "cancelled" }) "a" c).status = "absent" := by
      intro hbn
      have hcd := inv.cells_dom
      have har := inv.a_rows_dom
      have hbr := inv.b_rows_dom
      have hprev := inv.b_noreconfirm_blocks_a c hc
      grind [ABSENT, rowOf, setRow, canWithdraw, isUnsettled]
    exact { inv.setRow_nonabsent hcell hc (by simp [ABSENT]) hbo hsub hbnr with
      req_valid := inv.req_valid
      held_dom := inv.held_dom
    }
  | HostConnects => exact { inv with }
  | Dispatch =>
    rename_i cell c hcell_in hck _ hwr huns _
    have hc : c ∈ COMMANDS := by simpa using hck
    have hcell : cell = "a" ∨ cell = "b" := (inv.cells_dom cell).mp (by simpa using hcell_in)
    have hsub : (copyAt COMMANDS s.s c).status ≠ "none" := by
      rcases hcell with rfl | rfl
      · exact inv.row_a_implies_submitted c hc (by grind [isUnsettled, rowOf])
      · exact inv.row_b_implies_submitted c hc (by grind [isUnsettled, rowOf])
    have hbo : cell = "b" → s.s.owner = "b" := by
      intro hb
      rcases inv.owner_valid with ha | hb'
      · exfalso
        have hnw := (inv.b_epoch_a ha).2
        rw [hb] at hwr
        exact absurd (hnw.symm.trans hwr) (by decide)
      · exact hb'
    have hbnr : isUnsettled (rowAt (setRow s.s cell c { reconfirm := (rowOf s.s cell c).reconfirm, status := "unconfirmed" }) "b" c) = true ∧
        (rowAt (setRow s.s cell c { reconfirm := (rowOf s.s cell c).reconfirm, status := "unconfirmed" }) "b" c).reconfirm = false →
        (Map.get s.s.cells "a").writable = false ∨
        (rowAt (setRow s.s cell c { reconfirm := (rowOf s.s cell c).reconfirm, status := "unconfirmed" }) "a" c).status = "absent" := by
      intro hbn
      have hcd := inv.cells_dom
      have har := inv.a_rows_dom
      have hbr := inv.b_rows_dom
      have hprev := inv.b_noreconfirm_blocks_a c hc
      grind [rowOf, setRow, isUnsettled]
    have hae := inv.a_epoch
    have hbb := inv.b_epoch_b
    exact { inv.setRow_nonabsent hcell hc (by simp) hbo hsub hbnr with
      req_valid := fun m hm => by
        have := inv.req_valid
        grind [setRow]
    }
  | HostHandles =>
    rename_i m hm ans hans
    have hmv := inv.req_valid m hm
    have hc : m.cmd ∈ COMMANDS := hmv.1
    have hcell : m.cell = "a" ∨ m.cell = "b" := by rcases hmv.2 with ⟨h, _⟩ | ⟨h, _⟩ <;> simp [h]
    have hbo : m.cell = "b" → s.s.owner = "b" := by rcases hmv.2 with ⟨h, _⟩ | ⟨_, _, h⟩ <;> grind
    have hreq_sub : ∀ r ∈ Set.exclude s.s.requests (Set.ofList [m]),
        r.cmd ∈ COMMANDS ∧ ((r.cell = "a" ∧ r.epoch = 1) ∨ (r.cell = "b" ∧ r.epoch = 2 ∧ s.s.owner = "b")) :=
      fun r hr => inv.req_valid r (by grind)
    have hbase : CoreInv COMMANDS
        { s.s with
          requests := Set.exclude s.s.requests (Set.ofList [m])
          receipts := if m.epoch < s.s.hostEpoch then s.s.receipts else Set.union s.s.receipts (Set.ofList [m.cmd])
          held := if m.epoch < s.s.hostEpoch then s.s.held
            else if (!Set.mem m.cmd s.s.receipts) = true ∧ m.reconfirm = true then Set.union s.s.held (Set.ofList [m.cmd])
            else s.s.held
          runs := if m.epoch < s.s.hostEpoch then s.s.runs
            else if (!Set.mem m.cmd s.s.receipts) = true ∧ (!m.reconfirm) = true then Map.setBy s.s.runs m.cmd (fun n => n + 1)
            else s.s.runs } := by
      refine { inv with
        runs_dom := fun x => by have := inv.runs_dom; grind
        req_valid := hreq_sub
        held_dom := fun x hx => by have := inv.held_dom; grind
      }
    dsimp only
    split
    · rename_i hcond
      have hsub : (copyAt COMMANDS s.s m.cmd).status ≠ "none" := by
        rcases hcell with ha | hb
        · exact inv.row_a_implies_submitted m.cmd hc (by rw [ha] at hcond; grind [isUnsettled, rowOf])
        · exact inv.row_b_implies_submitted m.cmd hc (by rw [hb] at hcond; grind [isUnsettled, rowOf])
      by_cases hlt : m.epoch < s.s.hostEpoch
      · exfalso; omega
      · simp only [hlt, ↓reduceIte] at hbase ⊢
        refine hbase.setRow_nonabsent hcell hc (by simp [ABSENT]) hbo hsub ?_
        intro hbn
        have hcd := inv.cells_dom
        have har := inv.a_rows_dom
        have hbr := inv.b_rows_dom
        have hprev := inv.b_noreconfirm_blocks_a m.cmd hc
        grind [ABSENT, rowOf, setRow, isUnsettled]
    · by_cases hlt : m.epoch < s.s.hostEpoch
      · simp only [hlt, ↓reduceIte] at hbase ⊢; exact hbase
      · simp only [hlt, ↓reduceIte] at hbase ⊢; exact hbase
  | UserConfirms =>
    rename_i c hc_held
    have hc : c ∈ COMMANDS := inv.held_dom c hc_held
    refine { inv with
      runs_dom := fun x => by have := inv.runs_dom; grind
      held_dom := fun x hx => inv.held_dom x (by grind)
    }
  | Replicate =>
    refine { inv with
      replica_dom := inv.a_rows_dom
      replica_from_a := fun _ _ h => h
    }
  | LosslessSwitch =>
    have hcd := inv.cells_dom
    have hae := inv.a_epoch
    have har := inv.a_rows_dom
    have hce := inv.copy_epoch_bound
    have hra := inv.row_a_implies_submitted
    have haa := inv.submitted_in_a
    have hseen := inv.client_seen_bound
    have hcv := inv.client_cell_valid
    refine {
      cells_dom := by grind [takeOver]
      owner_valid := Or.inr rfl
      a_epoch := by grind [takeOver]
      a_writable_when_a := by intro h; simp [takeOver] at h
      b_epoch_a := by intro h; simp [takeOver] at h
      b_epoch_b := by intro _; grind [takeOver]
      a_rows_dom := by grind [takeOver]
      b_rows_dom := by grind [takeOver]
      replica_dom := inv.replica_dom
      runs_dom := inv.runs_dom
      clients_dom := inv.clients_dom
      client_copies_dom := inv.client_copies_dom
      client_seen_bound := by grind [takeOver]
      client_cell_valid := by grind [takeOver]
      b_absent_when_a := by intro h; simp [takeOver] at h
      copy_epoch_bound := by grind [takeOver]
      row_a_implies_submitted := by grind [takeOver]
      row_b_implies_submitted := by grind [takeOver]
      replica_from_a := by have := inv.replica_from_a; grind [takeOver]
      submitted_in_a := by grind [takeOver]
      submitted_in_b := by
        intro c hc ⟨_, h2⟩
        have := (hce c hc).2.2 h2
        grind
      b_noreconfirm_blocks_a := by intro c hc _; left; grind [takeOver]
      req_valid := by have := inv.req_valid; grind [takeOver]
      held_dom := inv.held_dom
    }
  | LossySwitch =>
    have hcd := inv.cells_dom
    have hae := inv.a_epoch
    have har := inv.a_rows_dom
    have hrepd := inv.replica_dom
    have hce := inv.copy_epoch_bound
    have hra := inv.row_a_implies_submitted
    have hrep := inv.replica_from_a
    have haa := inv.submitted_in_a
    have hseen := inv.client_seen_bound
    have hcv := inv.client_cell_valid
    refine {
      cells_dom := by grind [takeOver]
      owner_valid := Or.inr rfl
      a_epoch := by grind [takeOver]
      a_writable_when_a := by intro h; simp [takeOver] at h
      b_epoch_a := by intro h; simp [takeOver] at h
      b_epoch_b := by intro _; grind [takeOver]
      a_rows_dom := by grind [takeOver]
      b_rows_dom := by grind [takeOver]
      replica_dom := inv.replica_dom
      runs_dom := inv.runs_dom
      clients_dom := inv.clients_dom
      client_copies_dom := inv.client_copies_dom
      client_seen_bound := by grind [takeOver]
      client_cell_valid := by grind [takeOver]
      b_absent_when_a := by intro h; simp [takeOver] at h
      copy_epoch_bound := by grind [takeOver]
      row_a_implies_submitted := by grind [takeOver]
      row_b_implies_submitted := by grind [takeOver, isUnsettled]
      replica_from_a := by grind [takeOver]
      submitted_in_a := by grind [takeOver]
      submitted_in_b := by
        intro c hc ⟨_, h2⟩
        have := (hce c hc).2.2 h2
        grind
      b_noreconfirm_blocks_a := by intro c hc hbn; grind [takeOver, isUnsettled]
      req_valid := by have := inv.req_valid; grind [takeOver]
      held_dom := inv.held_dom
    }
  | ImportOldMailbox =>
    have hcd := inv.cells_dom
    have hae := inv.a_epoch
    have hbb := inv.b_epoch_b
    have har := inv.a_rows_dom
    have hbr := inv.b_rows_dom
    have hra := inv.row_a_implies_submitted
    have hrb := inv.row_b_implies_submitted
    have hrep := inv.replica_from_a
    have haa := inv.submitted_in_a
    have hab := inv.submitted_in_b
    refine {
      cells_dom := by grind
      owner_valid := inv.owner_valid
      a_epoch := by grind
      a_writable_when_a := by intro h; grind
      b_epoch_a := by intro h; grind
      b_epoch_b := by intro h; grind
      a_rows_dom := by grind
      b_rows_dom := by grind
      replica_dom := inv.replica_dom
      runs_dom := inv.runs_dom
      clients_dom := inv.clients_dom
      client_copies_dom := inv.client_copies_dom
      client_seen_bound := inv.client_seen_bound
      client_cell_valid := inv.client_cell_valid
      b_absent_when_a := by intro h; grind
      copy_epoch_bound := inv.copy_epoch_bound
      row_a_implies_submitted := by grind
      row_b_implies_submitted := by grind [rowOf, isUnsettled]
      replica_from_a := by grind
      submitted_in_a := by grind
      submitted_in_b := by grind [rowOf, isUnsettled]
      b_noreconfirm_blocks_a := by intro c hc _; left; grind
      req_valid := inv.req_valid
      held_dom := inv.held_dom
    }

/-- 一条指令已被无 `reconfirm` 派发或在未经用户二次确认的情况下已执行，它必与撤回/可撤回行彻底互斥。 -/
abbrev NonReconfirmDispatched (COMMANDS : Std.ExtTreeMap String String compare) (s : State_) (c : String) : Prop :=
  c ∉ s.withdrawn ∧
  ((Map.get s.cells "a").writable = true → ¬ canWithdraw (rowAt s "a" c)) ∧
  ¬ canWithdraw (rowAt s "b" c) ∧
  (rowAt s "a" c).status ≠ "cancelled" ∧
  (rowAt s "b" c).status ≠ "cancelled" ∧
  (Map.get s.replica c).status ≠ "cancelled" ∧
  (copyAt COMMANDS s c).status ≠ "none" ∧
  ((rowAt s "a" c).status ≠ "absent" ∨ (rowAt s "b" c).status ≠ "absent") ∧
  ((rowAt s "a" c).status = "absent" → (copyAt COMMANDS s c).epoch = 2)

structure ExecInv (COMMANDS : Std.ExtTreeMap String String compare) (s : State_) : Prop where
  runs_bound : ∀ c ∈ COMMANDS, 0 ≤ Map.get s.runs c ∧ Map.get s.runs c ≤ 1
  runs_in_receipts : ∀ c ∈ COMMANDS, Map.get s.runs c > 0 → c ∈ s.receipts
  withdrawn_dom : ∀ c ∈ s.withdrawn, c ∈ COMMANDS
  withdrawn_submitted : ∀ c ∈ s.withdrawn, (copyAt COMMANDS s c).status ≠ "none"
  withdrawn_blocks_noreconfirm : ∀ c ∈ s.withdrawn,
    ((Map.get s.cells "a").writable = true →
      ¬ (isUnsettled (rowAt s "a" c) = true ∧ (rowAt s "a" c).reconfirm = false)) ∧
    ¬ (isUnsettled (rowAt s "b" c) = true ∧ (rowAt s "b" c).reconfirm = false)
  held_inv : ∀ c ∈ s.held, c ∈ COMMANDS ∧ c ∈ s.receipts ∧ Map.get s.runs c = 0
  confirmed_inv : ∀ c ∈ s.confirmed, c ∈ COMMANDS ∧ c ∈ s.receipts ∧ c ∉ s.held ∧ Map.get s.runs c = 1
  req_noreconfirm : ∀ m ∈ s.requests, m.reconfirm = false → NonReconfirmDispatched COMMANDS s m.cmd
  unconfirmed_run : ∀ c ∈ COMMANDS, Map.get s.runs c > 0 ∧ c ∉ s.confirmed → NonReconfirmDispatched COMMANDS s c
  committed_in_receipts_a : ∀ c ∈ COMMANDS, (rowAt s "a" c).status = "committed" → c ∈ s.receipts
  committed_in_receipts_b : ∀ c ∈ COMMANDS, (rowAt s "b" c).status = "committed" → c ∈ s.receipts
  committed_in_receipts_r : ∀ c ∈ COMMANDS, (Map.get s.replica c).status = "committed" → c ∈ s.receipts
  cancelled_in_withdrawn_a : ∀ c ∈ COMMANDS, (rowAt s "a" c).status = "cancelled" → c ∈ s.withdrawn
  cancelled_in_withdrawn_b : ∀ c ∈ COMMANDS, (rowAt s "b" c).status = "cancelled" → c ∈ s.withdrawn
  cancelled_in_withdrawn_r : ∀ c ∈ COMMANDS, (Map.get s.replica c).status = "cancelled" → c ∈ s.withdrawn

theorem ExecInv.initial {COMMANDS} {th : Theory COMMANDS} {s : State (FieldAbstractType COMMANDS)}
    (h : Initial th s) : ExecInv COMMANDS s.s := by
  cases h
  constructor <;> simp only [Map.ofList, Map.empty, List.foldl] <;> grind [ABSENT, canWithdraw, CLIENTS]

private theorem ExecInv.setRow_committed {COMMANDS st cell cmd}
    (hcell : cell = "a" ∨ cell = "b")
    (hrec : cmd ∈ st.receipts)
    (hst : ExecInv COMMANDS st) :
    ExecInv COMMANDS (setRow st cell cmd { reconfirm := ABSENT.reconfirm, status := "committed" }) := by
  refine {
    runs_bound := hst.runs_bound
    runs_in_receipts := hst.runs_in_receipts
    withdrawn_dom := hst.withdrawn_dom
    withdrawn_submitted := hst.withdrawn_submitted
    withdrawn_blocks_noreconfirm := fun x hx => by
      have := hst.withdrawn_blocks_noreconfirm x hx
      grind [ABSENT, setRow, isUnsettled]
    held_inv := hst.held_inv
    confirmed_inv := hst.confirmed_inv
    req_noreconfirm := fun req hreq hnr => by
      obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9⟩ := hst.req_noreconfirm req hreq hnr
      rcases hcell with rfl | rfl <;> by_cases heq : req.cmd = cmd
      · subst heq; refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [ABSENT, setRow, canWithdraw]
      · refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [ABSENT, setRow, canWithdraw]
      · subst heq; refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [ABSENT, setRow, canWithdraw]
      · refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [ABSENT, setRow, canWithdraw]
    unconfirmed_run := fun x hx hr => by
      obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9⟩ := hst.unconfirmed_run x hx hr
      rcases hcell with rfl | rfl <;> by_cases heq : x = cmd
      · subst heq; refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [ABSENT, setRow, canWithdraw]
      · refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [ABSENT, setRow, canWithdraw]
      · subst heq; refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [ABSENT, setRow, canWithdraw]
      · refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [ABSENT, setRow, canWithdraw]
    committed_in_receipts_a := fun x hx => by
      have := hst.committed_in_receipts_a x hx; grind [ABSENT, setRow]
    committed_in_receipts_b := fun x hx => by
      have := hst.committed_in_receipts_b x hx; grind [ABSENT, setRow]
    committed_in_receipts_r := hst.committed_in_receipts_r
    cancelled_in_withdrawn_a := fun x hx => by
      have := hst.cancelled_in_withdrawn_a x hx; grind [ABSENT, setRow]
    cancelled_in_withdrawn_b := fun x hx => by
      have := hst.cancelled_in_withdrawn_b x hx; grind [ABSENT, setRow]
    cancelled_in_withdrawn_r := hst.cancelled_in_withdrawn_r
  }

set_option maxHeartbeats 2500000 in
theorem ExecInv.step {COMMANDS} {th : Theory COMMANDS} {s s' : State (FieldAbstractType COMMANDS)}
    (core : CoreInv COMMANDS s.s) (inv : ExecInv COMMANDS s.s)
    (h : Step th s s') :
    ExecInv COMMANDS s'.s := by
  cases h with
  | ClientConnects =>
    refine { inv with
      withdrawn_submitted := fun c hc => by
        have hcl := core.clients_dom; have := inv.withdrawn_submitted c hc; grind [CLIENTS]
      req_noreconfirm := fun m hm hnr => by
        have hcl := core.clients_dom; have := inv.req_noreconfirm m hm hnr; grind [CLIENTS]
      unconfirmed_run := fun c hc hr => by
        have hcl := core.clients_dom; have := inv.unconfirmed_run c hc hr; grind [CLIENTS]
    }
  | ClientDisconnects =>
    refine { inv with
      withdrawn_submitted := fun c hc => by
        have hcl := core.clients_dom; have := inv.withdrawn_submitted c hc; grind [CLIENTS]
      req_noreconfirm := fun m hm hnr => by
        have hcl := core.clients_dom; have := inv.req_noreconfirm m hm hnr; grind [CLIENTS]
      unconfirmed_run := fun c hc hr => by
        have hcl := core.clients_dom; have := inv.unconfirmed_run c hc hr; grind [CLIENTS]
    }
  | Submit =>
    rename_i c hck ans hans hne hwr hcp
    have hc : c ∈ COMMANDS := by simpa using hck
    have hcl : Map.get COMMANDS c ∈ s.s.clients := (core.clients_dom _).mpr ⟨c, hc, rfl⟩
    have hcv := core.client_cell_valid (Map.get COMMANDS c) hcl
    have hcd := core.cells_dom
    have har := core.a_rows_dom
    have hbr := core.b_rows_dom
    have hcldom := core.clients_dom
    have hccdom := core.client_copies_dom
    have hce := core.copy_epoch_bound c hc
    have hba := core.b_absent_when_a
    have hown := core.owner_valid
    have hba_ep := core.b_epoch_a
    have hra := core.row_a_implies_submitted c hc
    have hrb := core.row_b_implies_submitted c hc
    have hsa := core.submitted_in_a c hc
    have hsb := core.submitted_in_b c hc
    dsimp only
    split
    · rename_i habs
      have hcp_none : (copyAt COMMANDS s.s c).status = "none" := by
        rcases hcp with h0 | ⟨hs, he⟩
        · exact h0
        · exfalso
          rcases hcv with heq | ⟨ha, h1⟩ | ⟨hb, _, h2⟩
          · exact hne heq
          · rw [ha] at habs; exact hsa ⟨by rw [hs]; decide, by dsimp [copyAt]; omega⟩ (by simpa [rowOf] using habs)
          · rw [hb] at habs; exact hsb ⟨by rw [hs]; decide, by dsimp [copyAt]; omega⟩ (by simpa [rowOf] using habs)
      refine {
        runs_bound := inv.runs_bound
        runs_in_receipts := inv.runs_in_receipts
        withdrawn_dom := inv.withdrawn_dom
        withdrawn_submitted := fun x hx => by
          have := inv.withdrawn_submitted x hx
          by_cases hxc : x = c <;> grind [ABSENT, setRow, setCopy]
        withdrawn_blocks_noreconfirm := fun x hx => by
          have := inv.withdrawn_blocks_noreconfirm x hx
          have hws := inv.withdrawn_submitted x hx
          by_cases hxc : x = c <;> grind [ABSENT, setRow, setCopy, isUnsettled]
        held_inv := inv.held_inv
        confirmed_inv := inv.confirmed_inv
        req_noreconfirm := fun m hm hnr => by
          have := inv.req_noreconfirm m hm hnr
          have hv := core.req_valid m hm
          by_cases hmc : m.cmd = c <;> grind [ABSENT, rowOf, setRow, setCopy, canWithdraw]
        unconfirmed_run := fun x hx hr => by
          have := inv.unconfirmed_run x hx hr
          by_cases hxc : x = c <;> grind [ABSENT, rowOf, setRow, setCopy, canWithdraw]
        committed_in_receipts_a := fun x hx => by
          have := inv.committed_in_receipts_a x hx; grind [ABSENT, setRow, setCopy]
        committed_in_receipts_b := fun x hx => by
          have := inv.committed_in_receipts_b x hx; grind [ABSENT, setRow, setCopy]
        committed_in_receipts_r := inv.committed_in_receipts_r
        cancelled_in_withdrawn_a := fun x hx => by
          have := inv.cancelled_in_withdrawn_a x hx; grind [ABSENT, setRow, setCopy]
        cancelled_in_withdrawn_b := fun x hx => by
          have := inv.cancelled_in_withdrawn_b x hx; grind [ABSENT, setRow, setCopy]
        cancelled_in_withdrawn_r := inv.cancelled_in_withdrawn_r
      }
    · rename_i hnabs
      refine {
        runs_bound := inv.runs_bound
        runs_in_receipts := inv.runs_in_receipts
        withdrawn_dom := inv.withdrawn_dom
        withdrawn_submitted := fun x hx => by
          have := inv.withdrawn_submitted x hx
          by_cases hxc : x = c <;> grind [setCopy]
        withdrawn_blocks_noreconfirm := inv.withdrawn_blocks_noreconfirm
        held_inv := inv.held_inv
        confirmed_inv := inv.confirmed_inv
        req_noreconfirm := fun m hm hnr => by
          have := inv.req_noreconfirm m hm hnr
          have hv := core.req_valid m hm
          by_cases hmc : m.cmd = c <;> grind [rowOf, setCopy, canWithdraw]
        unconfirmed_run := fun x hx hr => by
          have := inv.unconfirmed_run x hx hr
          by_cases hxc : x = c <;> grind [rowOf, setCopy, canWithdraw]
        committed_in_receipts_a := inv.committed_in_receipts_a
        committed_in_receipts_b := inv.committed_in_receipts_b
        committed_in_receipts_r := inv.committed_in_receipts_r
        cancelled_in_withdrawn_a := inv.cancelled_in_withdrawn_a
        cancelled_in_withdrawn_b := inv.cancelled_in_withdrawn_b
        cancelled_in_withdrawn_r := inv.cancelled_in_withdrawn_r
      }
  | Reconcile =>
    rename_i c hck hne hwr hcp1 hcp2
    have hc : c ∈ COMMANDS := by simpa using hck
    have hcl : Map.get COMMANDS c ∈ s.s.clients := (core.clients_dom _).mpr ⟨c, hc, rfl⟩
    have hcv := core.client_cell_valid (Map.get COMMANDS c) hcl
    have hcd := core.cells_dom
    have har := core.a_rows_dom
    have hbr := core.b_rows_dom
    have hcldom := core.clients_dom
    have hccdom := core.client_copies_dom
    have hce := core.copy_epoch_bound c hc
    dsimp only
    split
    · refine {
        runs_bound := inv.runs_bound
        runs_in_receipts := inv.runs_in_receipts
        withdrawn_dom := inv.withdrawn_dom
        withdrawn_submitted := fun x hx => by
          have := inv.withdrawn_submitted x hx
          by_cases hxc : x = c <;> grind [setRow, setCopy]
        withdrawn_blocks_noreconfirm := fun x hx => by
          have := inv.withdrawn_blocks_noreconfirm x hx
          by_cases hxc : x = c <;> grind [setRow, setCopy, isUnsettled]
        held_inv := inv.held_inv
        confirmed_inv := inv.confirmed_inv
        req_noreconfirm := fun m hm hnr => by
          obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9⟩ := inv.req_noreconfirm m hm hnr
          have hv := core.req_valid m hm
          by_cases hmc : m.cmd = c
          · subst hmc; refine ⟨h1, ?_, ?_, ?_, ?_, h6, ?_, ?_, ?_⟩ <;> grind [rowOf, setRow, setCopy, canWithdraw]
          · refine ⟨h1, ?_, ?_, ?_, ?_, h6, ?_, ?_, ?_⟩ <;> grind [rowOf, setRow, setCopy, canWithdraw]
        unconfirmed_run := fun x hx hr => by
          obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9⟩ := inv.unconfirmed_run x hx hr
          by_cases hxc : x = c
          · subst hxc; refine ⟨h1, ?_, ?_, ?_, ?_, h6, ?_, ?_, ?_⟩ <;> grind [rowOf, setRow, setCopy, canWithdraw]
          · refine ⟨h1, ?_, ?_, ?_, ?_, h6, ?_, ?_, ?_⟩ <;> grind [rowOf, setRow, setCopy, canWithdraw]
        committed_in_receipts_a := fun x hx => by
          have := inv.committed_in_receipts_a x hx; grind [setRow, setCopy]
        committed_in_receipts_b := fun x hx => by
          have := inv.committed_in_receipts_b x hx; grind [setRow, setCopy]
        committed_in_receipts_r := inv.committed_in_receipts_r
        cancelled_in_withdrawn_a := fun x hx => by
          have := inv.cancelled_in_withdrawn_a x hx; grind [setRow, setCopy]
        cancelled_in_withdrawn_b := fun x hx => by
          have := inv.cancelled_in_withdrawn_b x hx; grind [setRow, setCopy]
        cancelled_in_withdrawn_r := inv.cancelled_in_withdrawn_r
      }
    · refine {
        runs_bound := inv.runs_bound
        runs_in_receipts := inv.runs_in_receipts
        withdrawn_dom := inv.withdrawn_dom
        withdrawn_submitted := fun x hx => by
          have := inv.withdrawn_submitted x hx
          by_cases hxc : x = c <;> grind [setCopy]
        withdrawn_blocks_noreconfirm := inv.withdrawn_blocks_noreconfirm
        held_inv := inv.held_inv
        confirmed_inv := inv.confirmed_inv
        req_noreconfirm := fun m hm hnr => by
          have := inv.req_noreconfirm m hm hnr
          have hv := core.req_valid m hm
          by_cases hmc : m.cmd = c <;> grind [rowOf, setCopy, canWithdraw]
        unconfirmed_run := fun x hx hr => by
          have := inv.unconfirmed_run x hx hr
          by_cases hxc : x = c <;> grind [rowOf, setCopy, canWithdraw]
        committed_in_receipts_a := inv.committed_in_receipts_a
        committed_in_receipts_b := inv.committed_in_receipts_b
        committed_in_receipts_r := inv.committed_in_receipts_r
        cancelled_in_withdrawn_a := inv.cancelled_in_withdrawn_a
        cancelled_in_withdrawn_b := inv.cancelled_in_withdrawn_b
        cancelled_in_withdrawn_r := inv.cancelled_in_withdrawn_r
      }
  | LearnOutcome =>
    rename_i c hck hne hacc heq hset
    have hc : c ∈ COMMANDS := by simpa using hck
    have hcl : Map.get COMMANDS c ∈ s.s.clients := (core.clients_dom _).mpr ⟨c, hc, rfl⟩
    have hcldom := core.clients_dom
    have hccdom := core.client_copies_dom
    refine { inv with
      withdrawn_submitted := fun x hx => by
        have := inv.withdrawn_submitted x hx
        by_cases hxc : x = c <;> grind [setCopy]
      req_noreconfirm := fun m hm hnr => by
        have := inv.req_noreconfirm m hm hnr
        by_cases hmc : m.cmd = c <;> grind [setCopy]
      unconfirmed_run := fun x hx hr => by
        have := inv.unconfirmed_run x hx hr
        by_cases hxc : x = c <;> grind [setCopy]
    }
  | Withdraw =>
    rename_i cl c hcl hck hne hwr hcw
    have hc : c ∈ COMMANDS := by simpa using hck
    have hcl_in : cl ∈ s.s.clients := (core.clients_dom cl).mpr (by simpa [CLIENTS] using hcl)
    have hcv := core.client_cell_valid cl hcl_in
    have hcd := core.cells_dom
    have har := core.a_rows_dom
    have hbr := core.b_rows_dom
    have hbnr := core.b_noreconfirm_blocks_a c hc
    have hra := core.row_a_implies_submitted c hc
    have hrb := core.row_b_implies_submitted c hc
    refine {
      runs_bound := inv.runs_bound
      runs_in_receipts := inv.runs_in_receipts
      withdrawn_dom := by have := inv.withdrawn_dom; grind
      withdrawn_submitted := fun x hx => by
        by_cases hxc : x = c
        · subst hxc; grind [ABSENT, rowOf, setRow, canWithdraw]
        · have := inv.withdrawn_submitted x (by grind); grind [setRow]
      withdrawn_blocks_noreconfirm := fun x hx => by
        by_cases hxc : x = c
        · subst hxc; grind [ABSENT, rowOf, setRow, canWithdraw, isUnsettled]
        · have := inv.withdrawn_blocks_noreconfirm x (by grind); grind [ABSENT, setRow, isUnsettled]
      held_inv := inv.held_inv
      confirmed_inv := inv.confirmed_inv
      req_noreconfirm := fun m hm hnr => by
        have := inv.req_noreconfirm m hm hnr
        by_cases hmc : m.cmd = c <;> grind [ABSENT, rowOf, setRow, canWithdraw]
      unconfirmed_run := fun x hx hr => by
        have := inv.unconfirmed_run x hx hr
        by_cases hxc : x = c <;> grind [ABSENT, rowOf, setRow, canWithdraw]
      committed_in_receipts_a := fun x hx => by
        have := inv.committed_in_receipts_a x hx; grind [ABSENT, setRow]
      committed_in_receipts_b := fun x hx => by
        have := inv.committed_in_receipts_b x hx; grind [ABSENT, setRow]
      committed_in_receipts_r := inv.committed_in_receipts_r
      cancelled_in_withdrawn_a := fun x hx => by
        have := inv.cancelled_in_withdrawn_a x hx; grind [ABSENT, setRow]
      cancelled_in_withdrawn_b := fun x hx => by
        have := inv.cancelled_in_withdrawn_b x hx; grind [ABSENT, setRow]
      cancelled_in_withdrawn_r := fun x hx => by
        have := inv.cancelled_in_withdrawn_r x hx; grind [setRow]
    }
  | HostConnects => exact { inv with }
  | Dispatch =>
    rename_i cell c hcell_in hck _ hwr huns _
    have hc : c ∈ COMMANDS := by simpa using hck
    have hcell : cell = "a" ∨ cell = "b" := (core.cells_dom cell).mp (by simpa using hcell_in)
    have hcd := core.cells_dom
    have har := core.a_rows_dom
    have hbr := core.b_rows_dom
    have hra := core.row_a_implies_submitted c hc
    have hrb := core.row_b_implies_submitted c hc
    have hsa := core.submitted_in_a c hc
    have hce := core.copy_epoch_bound c hc
    have hseen := core.client_seen_bound (Map.get COMMANDS c) ((core.clients_dom _).mpr ⟨c, hc, rfl⟩)
    have hbnr := core.b_noreconfirm_blocks_a c hc
    have hca := inv.cancelled_in_withdrawn_a c hc
    have hcb := inv.cancelled_in_withdrawn_b c hc
    have hcr := inv.cancelled_in_withdrawn_r c hc
    have hwnr := inv.withdrawn_blocks_noreconfirm c
    have hdispatched_new : (rowOf s.s cell c).reconfirm = false →
        NonReconfirmDispatched COMMANDS
          (setRow s.s cell c { reconfirm := (rowOf s.s cell c).reconfirm, status := "unconfirmed" }) c := by
      intro hnr
      have hnw : c ∉ s.s.withdrawn := by
        intro hw
        rcases hcell with rfl | rfl
        · exact (hwnr hw).1 hwr ⟨by simpa [rowOf] using huns, by simpa [rowOf] using hnr⟩
        · exact (hwnr hw).2 ⟨by simpa [rowOf] using huns, by simpa [rowOf] using hnr⟩
      have hsub : (copyAt COMMANDS s.s c).status ≠ "none" := by
        rcases hcell with rfl | rfl
        · exact hra (by grind [rowOf, isUnsettled])
        · exact hrb (by grind [rowOf, isUnsettled])
      have hep2 : (rowAt s.s "a" c).status = "absent" → (copyAt COMMANDS s.s c).epoch = 2 := by
        intro ha_abs
        obtain ⟨_, hrange, _⟩ := hce
        have h12 := hrange hsub
        have hle2 := hseen.2.2
        by_contra hne2
        have hep1 : (copyAt COMMANDS s.s c).epoch = 1 := by omega
        exact hsa ⟨hsub, hep1⟩ ha_abs
      have hna_can : (rowAt s.s "a" c).status ≠ "cancelled" := fun h => hnw (hca h)
      have hnb_can : (rowAt s.s "b" c).status ≠ "cancelled" := fun h => hnw (hcb h)
      have hnr_can : (Map.get s.s.replica c).status ≠ "cancelled" := fun h => hnw (hcr h)
      rcases hcell with rfl | rfl
      · refine ⟨hnw, ?_, ?_, ?_, ?_, hnr_can, hsub, ?_, ?_⟩
        · intro _; grind [setRow, canWithdraw]
        · intro hcw
          have huns_b : isUnsettled (rowAt s.s "b" c) = true ∧ (rowAt s.s "b" c).reconfirm = false := by
            grind [setRow, canWithdraw, isUnsettled]
          rcases hbnr huns_b with hnw_a | habs_a
          · exact absurd (hnw_a.symm.trans hwr) (by decide)
          · grind [rowOf, isUnsettled]
        · grind [setRow]
        · grind [setRow]
        · left; grind [setRow]
        · intro h; exfalso; grind [setRow]
      · refine ⟨hnw, ?_, ?_, ?_, ?_, hnr_can, hsub, ?_, ?_⟩
        · intro hwa hcw
          have huns_b : isUnsettled (rowAt s.s "b" c) = true ∧ (rowAt s.s "b" c).reconfirm = false := by
            grind [rowOf]
          rcases hbnr huns_b with hnw_a | habs_a
          · grind [setRow]
          · grind [setRow, canWithdraw]
        · grind [setRow, canWithdraw]
        · grind [setRow]
        · grind [setRow]
        · right; grind [setRow]
        · intro h; exact hep2 (by grind [setRow])
    refine {
      runs_bound := inv.runs_bound
      runs_in_receipts := inv.runs_in_receipts
      withdrawn_dom := inv.withdrawn_dom
      withdrawn_submitted := inv.withdrawn_submitted
      withdrawn_blocks_noreconfirm := fun x hx => by
        have := inv.withdrawn_blocks_noreconfirm x hx
        by_cases hxc : x = c <;> grind [rowOf, setRow, isUnsettled]
      held_inv := inv.held_inv
      confirmed_inv := inv.confirmed_inv
      req_noreconfirm := fun m hm hnr => by
        by_cases hnew : m = { cell := cell, epoch := (Map.get s.s.cells cell).epoch, cmd := c, reconfirm := (rowOf s.s cell c).reconfirm }
        · subst hnew
          exact hdispatched_new hnr
        · have hm_old : m ∈ s.s.requests := by grind
          obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9⟩ := inv.req_noreconfirm m hm_old hnr
          rcases hcell with rfl | rfl <;> by_cases hmc : m.cmd = c
          · subst hmc; refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [setRow, canWithdraw]
          · refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [setRow, canWithdraw]
          · subst hmc; refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [setRow, canWithdraw]
          · refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [setRow, canWithdraw]
      unconfirmed_run := fun x hx hr => by
        obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9⟩ := inv.unconfirmed_run x hx hr
        rcases hcell with rfl | rfl <;> by_cases hxc : x = c
        · subst hxc; refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [setRow, canWithdraw]
        · refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [setRow, canWithdraw]
        · subst hxc; refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [setRow, canWithdraw]
        · refine ⟨h1, ?_, ?_, ?_, ?_, h6, h7, ?_, ?_⟩ <;> grind [setRow, canWithdraw]
      committed_in_receipts_a := fun x hx => by
        have := inv.committed_in_receipts_a x hx; grind [setRow]
      committed_in_receipts_b := fun x hx => by
        have := inv.committed_in_receipts_b x hx; grind [setRow]
      committed_in_receipts_r := inv.committed_in_receipts_r
      cancelled_in_withdrawn_a := fun x hx => by
        have := inv.cancelled_in_withdrawn_a x hx; grind [setRow]
      cancelled_in_withdrawn_b := fun x hx => by
        have := inv.cancelled_in_withdrawn_b x hx; grind [setRow]
      cancelled_in_withdrawn_r := inv.cancelled_in_withdrawn_r
    }
  | HostHandles =>
    rename_i m hm ans hans
    have hmv := core.req_valid m hm
    have hc : m.cmd ∈ COMMANDS := hmv.1
    have hcell : m.cell = "a" ∨ m.cell = "b" := by rcases hmv.2 with ⟨h, _⟩ | ⟨h, _⟩ <;> simp [h]
    dsimp only
    by_cases hlt : m.epoch < s.s.hostEpoch
    · have hnotge : ¬ (m.epoch ≥ s.s.hostEpoch) := by omega
      simp only [hlt, hnotge, false_and, and_false, ↓reduceIte]
      refine { inv with
        req_noreconfirm := fun req hreq hnr => inv.req_noreconfirm req (by grind) hnr
      }
    · have hrund := core.runs_dom
      have hrb := inv.runs_bound
      have hrr := inv.runs_in_receipts
      have hhi := inv.held_inv
      have hci := inv.confirmed_inv
      have hrn := inv.req_noreconfirm
      have hur := inv.unconfirmed_run
      have hdone : ExecInv COMMANDS
          { s.s with
            requests := Set.exclude s.s.requests (Set.ofList [m])
            receipts := Set.union s.s.receipts (Set.ofList [m.cmd])
            held :=
              if (!Set.mem m.cmd s.s.receipts) = true ∧ m.reconfirm = true then
                Set.union s.s.held (Set.ofList [m.cmd])
              else s.s.held
            runs :=
              if (!Set.mem m.cmd s.s.receipts) = true ∧ (!m.reconfirm) = true then
                Map.setBy s.s.runs m.cmd (fun n => n + 1)
              else s.s.runs } := by
        refine {
          runs_bound := by intro x hx; have := hrb x hx; have := hrr x hx; grind
          runs_in_receipts := by intro x hx; have := hrr x hx; grind
          withdrawn_dom := inv.withdrawn_dom
          withdrawn_submitted := inv.withdrawn_submitted
          withdrawn_blocks_noreconfirm := inv.withdrawn_blocks_noreconfirm
          held_inv := by intro x hx; have := hhi x; have := hrr x; have := hrb x; grind
          confirmed_inv := by intro x hx; have := hci x hx; grind
          req_noreconfirm := fun req hreq hnr => inv.req_noreconfirm req (by grind) hnr
          unconfirmed_run := fun x hx hr => by
            by_cases hxm : x = m.cmd
            · subst hxm
              by_cases hnr : m.reconfirm = false
              · exact hrn m hm hnr
              · have hre : m.reconfirm = true := by cases h : m.reconfirm <;> simp_all
                have hgt : Map.get s.s.runs m.cmd > 0 := by
                  have h1 := hr.1
                  simp only [hre, Bool.not_true, Bool.false_eq_true, and_false, ↓reduceIte] at h1
                  exact h1
                exact hur m.cmd hx ⟨hgt, hr.2⟩
            · have hgt : Map.get s.s.runs x > 0 := by
                have h1 := hr.1
                dsimp only at h1
                grind
              exact hur x hx ⟨hgt, hr.2⟩
          committed_in_receipts_a := fun x hx hst => by
            have := inv.committed_in_receipts_a x hx hst; grind
          committed_in_receipts_b := fun x hx hst => by
            have := inv.committed_in_receipts_b x hx hst; grind
          committed_in_receipts_r := fun x hx hst => by
            have := inv.committed_in_receipts_r x hx hst; grind
          cancelled_in_withdrawn_a := inv.cancelled_in_withdrawn_a
          cancelled_in_withdrawn_b := inv.cancelled_in_withdrawn_b
          cancelled_in_withdrawn_r := inv.cancelled_in_withdrawn_r
        }
      simp only [hlt, ↓reduceIte]
      split
      · exact ExecInv.setRow_committed hcell (by grind) hdone
      · exact hdone
  | UserConfirms =>
    rename_i c hc_held
    have hhi := inv.held_inv c hc_held
    have hrund := core.runs_dom
    refine { inv with
      runs_bound := by have := inv.runs_bound; grind
      runs_in_receipts := by have := inv.runs_in_receipts; grind
      held_inv := by have := inv.held_inv; grind
      confirmed_inv := by have := inv.confirmed_inv; grind
      unconfirmed_run := fun x hx hr => by have := inv.unconfirmed_run x hx; grind
    }
  | Replicate =>
    refine { inv with
      req_noreconfirm := fun m hm hnr => by
        have := inv.req_noreconfirm m hm hnr; grind
      unconfirmed_run := fun c hc hr => by
        have := inv.unconfirmed_run c hc hr; grind
      committed_in_receipts_r := inv.committed_in_receipts_a
      cancelled_in_withdrawn_r := inv.cancelled_in_withdrawn_a
    }
  | LosslessSwitch =>
    have hcd := core.cells_dom
    have har := core.a_rows_dom
    have hba := core.b_absent_when_a
    have hawa := core.a_writable_when_a
    refine {
      runs_bound := inv.runs_bound
      runs_in_receipts := inv.runs_in_receipts
      withdrawn_dom := inv.withdrawn_dom
      withdrawn_submitted := inv.withdrawn_submitted
      withdrawn_blocks_noreconfirm := fun x hx => by
        have := inv.withdrawn_blocks_noreconfirm x hx
        grind [takeOver, isUnsettled]
      held_inv := inv.held_inv
      confirmed_inv := inv.confirmed_inv
      req_noreconfirm := fun m hm hnr => by
        have hcmd := (core.req_valid m hm).1
        have := inv.req_noreconfirm m hm hnr; grind [takeOver, canWithdraw]
      unconfirmed_run := fun x hx hr => by
        have := inv.unconfirmed_run x hx hr; grind [takeOver, canWithdraw]
      committed_in_receipts_a := by have := inv.committed_in_receipts_a; grind [takeOver]
      committed_in_receipts_b := by have := inv.committed_in_receipts_a; grind [takeOver]
      committed_in_receipts_r := inv.committed_in_receipts_r
      cancelled_in_withdrawn_a := by have := inv.cancelled_in_withdrawn_a; grind [takeOver]
      cancelled_in_withdrawn_b := by have := inv.cancelled_in_withdrawn_a; grind [takeOver]
      cancelled_in_withdrawn_r := inv.cancelled_in_withdrawn_r
    }
  | LossySwitch =>
    have hcd := core.cells_dom
    have hrepd := core.replica_dom
    have hba := core.b_absent_when_a
    refine {
      runs_bound := inv.runs_bound
      runs_in_receipts := inv.runs_in_receipts
      withdrawn_dom := inv.withdrawn_dom
      withdrawn_submitted := inv.withdrawn_submitted
      withdrawn_blocks_noreconfirm := fun x hx => by
        have hxd := inv.withdrawn_dom x hx
        have := inv.withdrawn_blocks_noreconfirm x hx
        grind [takeOver, isUnsettled]
      held_inv := inv.held_inv
      confirmed_inv := inv.confirmed_inv
      req_noreconfirm := fun m hm hnr => by
        have hcmd := (core.req_valid m hm).1
        have := inv.req_noreconfirm m hm hnr; grind [takeOver, isUnsettled, canWithdraw]
      unconfirmed_run := fun x hx hr => by
        have := inv.unconfirmed_run x hx hr; grind [takeOver, isUnsettled, canWithdraw]
      committed_in_receipts_a := by have := inv.committed_in_receipts_a; grind [takeOver]
      committed_in_receipts_b := by have := inv.committed_in_receipts_r; grind [takeOver, isUnsettled]
      committed_in_receipts_r := inv.committed_in_receipts_r
      cancelled_in_withdrawn_a := by have := inv.cancelled_in_withdrawn_a; grind [takeOver]
      cancelled_in_withdrawn_b := by have := inv.cancelled_in_withdrawn_r; grind [takeOver, isUnsettled]
      cancelled_in_withdrawn_r := inv.cancelled_in_withdrawn_r
    }
  | ImportOldMailbox =>
    have hcd := core.cells_dom
    have har := core.a_rows_dom
    have hbr := core.b_rows_dom
    refine {
      runs_bound := inv.runs_bound
      runs_in_receipts := inv.runs_in_receipts
      withdrawn_dom := inv.withdrawn_dom
      withdrawn_submitted := inv.withdrawn_submitted
      withdrawn_blocks_noreconfirm := fun x hx => by
        have hxd := inv.withdrawn_dom x hx
        have := inv.withdrawn_blocks_noreconfirm x hx
        grind [rowOf, isUnsettled]
      held_inv := inv.held_inv
      confirmed_inv := inv.confirmed_inv
      req_noreconfirm := fun m hm hnr => by
        have hcmd := (core.req_valid m hm).1
        have := inv.req_noreconfirm m hm hnr; grind [rowOf, isUnsettled, canWithdraw]
      unconfirmed_run := fun x hx hr => by
        have := inv.unconfirmed_run x hx hr; grind [rowOf, isUnsettled, canWithdraw]
      committed_in_receipts_a := by have := inv.committed_in_receipts_a; grind
      committed_in_receipts_b := by have := inv.committed_in_receipts_b; grind [rowOf, isUnsettled]
      committed_in_receipts_r := inv.committed_in_receipts_r
      cancelled_in_withdrawn_a := by have := inv.cancelled_in_withdrawn_a; grind
      cancelled_in_withdrawn_b := by have := inv.cancelled_in_withdrawn_b; grind [rowOf, isUnsettled]
      cancelled_in_withdrawn_r := inv.cancelled_in_withdrawn_r
    }

theorem reachable_both : ∀ {COMMANDS} (th : Theory COMMANDS) s,
    (relationalTransitionSystem COMMANDS).reachable th s →
    CoreInv COMMANDS s.s ∧ ExecInv COMMANDS s.s := by
  intro COMMANDS
  refine reachable_induction
    (fun _ s => CoreInv COMMANDS s.s ∧ ExecInv COMMANDS s.s)
    (fun _ _ _ h => ⟨CoreInv.initial h, ExecInv.initial h⟩)
    (fun _ _ _ _ ⟨hc, he⟩ h => ⟨CoreInv.step hc h, ExecInv.step hc he h⟩)

theorem runsAtMostOnce_holds : holds% runsAtMostOnce := by
  intro COMMANDS th s h
  have inv := (reachable_both th s h).2
  simp [runsAtMostOnce]
  intro c hc
  exact (inv.runs_bound c hc).2

theorem withdrawnStaysWithdrawn_holds : holds% withdrawnStaysWithdrawn := by
  intro COMMANDS th s h
  have inv := (reachable_both th s h).2
  simp [withdrawnStaysWithdrawn]
  intro c hcw hrun
  by_contra hnc
  have hc := inv.withdrawn_dom c hcw
  exact (inv.unconfirmed_run c hc ⟨hrun, hnc⟩).1 hcw

theorem acceptedIsNotLost_holds : holds% acceptedIsNotLost := by
  intro COMMANDS th s h
  have inv := (reachable_both th s h).1
  simp [acceptedIsNotLost, rowOf]
  intro c hc hacc
  obtain ⟨_, hrange, _⟩ := inv.copy_epoch_bound c hc
  have hne : (copyAt COMMANDS s.s c).status ≠ "none" := by
    intro h0; exact absurd (h0.symm.trans hacc) (by decide)
  obtain ⟨hge1, hle⟩ := hrange hne
  have hseen := (inv.client_seen_bound (Map.get COMMANDS c) ((inv.clients_dom _).mpr ⟨c, hc, rfl⟩)).2.2
  have hown := inv.owner_valid
  have hgoal : (rowAt s.s s.s.owner c).status ≠ "absent" ∨
      (copyAt COMMANDS s.s c).epoch < (Map.get s.s.cells s.s.owner).epoch := by
    rcases hown with ha | hb
    · rw [ha]
      have hseen1 := (inv.client_seen_bound (Map.get COMMANDS c) ((inv.clients_dom _).mpr ⟨c, hc, rfl⟩)).2.1 ha
      have hep1 : (copyAt COMMANDS s.s c).epoch = 1 := by omega
      exact Or.inl (inv.submitted_in_a c hc ⟨hne, hep1⟩)
    · rw [hb]
      by_cases hep2 : (copyAt COMMANDS s.s c).epoch = 2
      · exact Or.inl (inv.submitted_in_b c hc ⟨hne, hep2⟩)
      · have hbe := (inv.b_epoch_b hb).1
        exact Or.inr (by omega)
  exact hgoal

theorem settledOutcomeIsTrue_holds : holds% settledOutcomeIsTrue := by
  intro COMMANDS th s h
  obtain ⟨core, inv⟩ := reachable_both th s h
  simp [settledOutcomeIsTrue, rowOf]
  intro c hc
  have hown := core.owner_valid
  have hgoal :
      ((rowAt s.s s.s.owner c).status = "committed" → c ∈ s.s.receipts) ∧
      ((rowAt s.s s.s.owner c).status = "cancelled" → Map.get s.s.runs c = 0 ∨ c ∈ s.s.confirmed) := by
    rcases hown with ha | hb
    · rw [ha]
      refine ⟨inv.committed_in_receipts_a c hc, fun hcan => ?_⟩
      by_cases hconf : c ∈ s.s.confirmed
      · exact Or.inr hconf
      · left
        have hrb := inv.runs_bound c hc
        by_contra hnz
        have hpos : Map.get s.s.runs c > 0 := by omega
        exact (inv.unconfirmed_run c hc ⟨hpos, hconf⟩).2.2.2.1 hcan
    · rw [hb]
      refine ⟨inv.committed_in_receipts_b c hc, fun hcan => ?_⟩
      by_cases hconf : c ∈ s.s.confirmed
      · exact Or.inr hconf
      · left
        have hrb := inv.runs_bound c hc
        by_contra hnz
        have hpos : Map.get s.s.runs c > 0 := by omega
        exact (inv.unconfirmed_run c hc ⟨hpos, hconf⟩).2.2.2.2.1 hcan
  exact hgoal
