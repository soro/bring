From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import surface_iSP protocols.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankProtocol Endpoints Reclamation TicketSupply ReaderProgress.
Require Import iris.prelude.options.

Section agreement.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ, !ticketSupplyG Σ, !mono_natG Σ}.
  Variables (q : ring_layout) (item : nat → val) (g : endpoint_names).

  (** The consumer carries the handle of the bank whose acquire established
      its cached end. The producer owns that bank's current writer. *)
  Local Lemma cached_within_issued source t v cached issued :
    (0 < bank_count q)%Z →
    publication_writers (all_banks q g) (publication q item g) (word q) issued -∗
    bank_reader (publication q item g) (word q)
      (bank_loc q source) t cached v (bank_id q g source) ={⊤}=∗
    ⌜(cached ≤ issued)%nat⌝ ∗
    publication_writers (all_banks q g) (publication q item g) (word q) issued.
  Proof.
    iIntros (Hb) "Writers #Source".
    destruct (elem_of_list_lookup_1 _ _ (bank_for_member q g source Hb)) as [k Hlookup].
    iDestruct (big_sepL_lookup_acc _ _ k _ Hlookup with "Writers") as "[W Rest]".
    iDestruct "W" as (tw latest value Hlatest) "W".
    iMod (bank_reader_bounded with "W Source") as "[%Horder W]".
    iModIntro. iSplit; first (iPureIntro; lia). iApply "Rest".
    iExists tw, latest, value. by iFrame.
  Qed.

  (** At an endpoint handoff the absolute tickets form one bounded interval.
      This is a proof-only observation of ownership; the program need not
      issue another load to either publication or reclamation metadata. *)
  Lemma endpoint_agreement issued grant pos cached released :
    (0 < bank_count q)%Z →
    writer_endpoint q item g issued grant -∗ reader_endpoint q item g pos cached released
      ={⊤}=∗ ⌜(grant ≤ released ≤ pos ∧ pos ≤ cached ≤ issued ∧
              issued ≤ pos + ring_capacity q)%nat⌝ ∗
      writer_endpoint q item g issued grant ∗ reader_endpoint q item g pos cached released.
  Proof.
    iIntros (Hb) "Writer Reader".
    iDestruct "Writer" as "(%Hw & Reuse & Slots & Writers & #Complete & #Published &
                            #Initial & #Reused & #Grant & Limit)".
    iDestruct "Reader" as "(%Hr & Progress & Read & #Retired & #Prefix & #Floor &
                            #Readers & #Source & Cursor & Boundary)".
    iDestruct "Source" as (source tr v) "#S".
    iMod (cached_within_issued source tr v cached issued Hb with "Writers S")
      as "[%Hcache Writers]".
    iDestruct "Grant" as (tg vg) "#G". iDestruct "Cursor" as (tw) "W".
    iMod (bank_reader_bounded with "W G") as "[%Hgrant W]".
    iModIntro. iSplit; first (iPureIntro; lia).
    iSplitL "Reuse Slots Writers Limit".
    - rewrite /writer_endpoint. iFrame "Reuse Slots Writers Complete Published Initial Reused Limit".
      iSplit; first done. iExists tg, vg. done.
    - rewrite /reader_endpoint. iFrame "Progress Read Retired Prefix Floor Readers Boundary".
      iSplit; first done. iSplit; [iExists source, tr, v | iExists tw]; done.
  Qed.
End agreement.
