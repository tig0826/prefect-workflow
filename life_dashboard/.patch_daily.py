import pathlib
p = pathlib.Path.home() / "mnt/life_dashboard/ai_feedback/daily_flow.py"
s = p.read_text()

def rep(a, b):
    global s
    assert s.count(a) == 1, a[:80]
    s = s.replace(a, b)

rep("from ai_feedback import issue_tracker as it\n",
    "from ai_feedback import condition as cond\nfrom ai_feedback import issue_tracker as it\n")

rep('''_OUTPUT_RULES = """\\''', '''_MODE_CARE = """\\
## 見守りモード（`condition.level` が 1 以上の日に追加される）

`condition` は、この人の普段（直近8〜35日前）と比べて**数日続いている変化**と、
夜・朝のデリバリーや普段より多い食事などの**できごと**をまとめたものです。
1日だけの変動は入っていません。`level`: 1 = 注意 / 2 = 警戒。

気分の落ち込みや自律神経の乱れは、本人が自覚するより先に生活に出ることが多い。
典型的には **睡眠の乱れ（寝つけない・寝すぎる・就寝が後ろにずれる）→ 疲れやすさ →
受け身の娯楽への置き換わり → 活動・食事・人付き合いの変化** の順に広がります。
今日はこの見方でデータを読み、**いつもより手厚く、やさしく**書いてください。

### 読み方（医学的な一般知見に基づく。一般知見であることは明示する）
- **睡眠**: 不眠も過眠も、気分の変化の早い段階でよく見られる。就寝時刻の後ろずれは
  体内時計のずれ（社会的時差ぼけ）につながり、それ自体が気分を下げる方向に働くと考えられている
- **安静時心拍の上昇・心拍変動（HRV）の低下**: 交感神経が優位で回復が追いついていない状態の目印。
  ただし**風邪などの体調不良、飲酒、暑さ、強い運動、寝不足**でも同じ動きをする。
  他の説明がつくかを必ず先に考え、断定しないこと
- **夜や朝のデリバリー・普段より多い食事**: 疲労やストレスで自炊・外出の気力が落ちたとき、
  夜更かしで空腹になったときに増えやすい。夜遅い食事は睡眠の質も下げやすく、悪循環の入口になる。
  **責める材料ではなく「疲れのサイン」として扱う**
- **受け身の娯楽の増加・活動の減少・記録の途切れ**: 気力の低下や「何もしたくない」状態の表れのことがある。
  怠けの証拠として読まないこと
- 一つひとつは誰にでも起きる。**複数が同時に・数日続いている**ことに意味がある

### 書き方
- まず、ここ数日いつもと違う様子が続いていることを、責めない言い方で1文で伝える
- 数値を並べない。悪い指標を積み上げて危機感を煽らない。type "danger" は使わない
- 新しい実験・処方は出さない（今は負荷を増やす時期ではない）。進行中の実験の実況も短く
- 提案は**負荷の小さい行動を1つだけ**。根拠のある定番から、データに合うものを選ぶ:
  起きる時刻だけはそろえる（寝る時刻より効く）／起きてから早めに外の光を浴びる・少し歩く／
  食事を決まった時間に軽めにとる／夜は画面を早めに切り上げる／誰かと少し話す
- 「データ上はこう見えるが、実際はどうか」と本人の感覚を確かめる余地を残す
- 診断名を出さない。「うつ」「自律神経失調症」などと決めつけない

### 警戒（level 2）の日に加えること
- こういう状態が**2週間ほど続くとき**や、眠れない・食べられない・何をしても楽しくない状態が
  続くときは、一人で抱えずに誰かに話すことを、やわらかく1文で勧める
- `care_contacts` があれば、その中から1つを名前で挙げてよい（無ければ一般的な言い方にとどめる）
- 件数は2〜3件に抑える
"""

_OUTPUT_RULES = """\\''')

# ctx に condition を入れる（モード判定の後）
rep('''    ctx["mode"] = detect_mode(ctx)
    return ctx
''', '''    ctx["mode"] = detect_mode(ctx)
    return ctx


def attach_condition(ctx: dict, day_date: str) -> dict | None:
    """見守りの段階を判定して ctx に入れる。失敗しても日次FBは止めない。"""
    try:
        prev = cond.previous_level(day_date)
        result = cond.evaluate_and_save(day_date)
    except Exception as ex:  # noqa: BLE001
        print(f"⚠️ コンディション判定に失敗（見守りなしで続行）: {ex}")
        return None
    ctx["condition"] = {
        "level": result["level"],
        "level_label": result["level_label"],
        "signals": result["signals"],
        "events": result["events"],
        "escalation_reason": result["escalation_reason"],
    }
    if result["level"] >= 2:
        contacts = cond.load_contacts()
        if contacts:
            ctx["care_contacts"] = contacts
    try:
        cond.maybe_alert(result, prev)
    except Exception as ex:  # noqa: BLE001
        print(f"⚠️ 見守りメールの送信に失敗: {ex}")
    return result
''')

rep('''    mode = (ctx.get("mode") or {}).get("mode", "optimize")
    prompt = "\\n".join([
        _MAIN_PROMPT_HEADER,
        _MODE_STABILIZE if mode == "stabilize" else _MODE_OPTIMIZE,
        _OUTPUT_RULES,''', '''    mode = (ctx.get("mode") or {}).get("mode", "optimize")
    care = ((ctx.get("condition") or {}).get("level") or 0) >= 1
    prompt = "\\n".join([
        _MAIN_PROMPT_HEADER,
        _MODE_STABILIZE if mode == "stabilize" else _MODE_OPTIMIZE,
        # 見守りは安定化/最適化と重ねて使う（安定化の日でも、続いている変化の読み方は要る）
        _MODE_CARE if care else "",
        _OUTPUT_RULES,''')

rep('''    ctx = build_daily_context(day_date, night_date, eval_date=day_date)
    mode = (ctx.get("mode") or {}).get("mode")
    print(f"   モード: {mode} {(ctx.get('mode') or {}).get('reasons') or ''}")''',
'''    ctx = build_daily_context(day_date, night_date, eval_date=day_date)
    attach_condition(ctx, day_date)
    mode = (ctx.get("mode") or {}).get("mode")
    print(f"   モード: {mode} {(ctx.get('mode') or {}).get('reasons') or ''}")
    if ctx.get("condition"):
        print(f"   見守り: {ctx['condition']['level_label']}")''')

rep('''        "mode": mode,
        "messages": len(messages),''', '''        "mode": mode,
        "condition_level": (ctx.get("condition") or {}).get("level"),
        "messages": len(messages),''')
rep("- 件数: 最適化モードは3〜4件、安定化モードは1〜2件\n", "- 件数: 最適化モードは3〜4件、安定化モードは1〜2件（見守りモードの警戒の日は2〜3件）\n")
p.write_text(s)
print("patched")
