# SGML2SQL ― PMDA「マイ医薬品」SGML → PostgreSQL 変換ツール群

## 概要
**SGML2SQL** は、PMDA が提供する **[「マイ医薬品」サービス](https://push.info.pmda.go.jp/mypage/view/mypage/login.html)からダウンロードした SGML 形式の薬剤添付文書** を、
**[OQSDrug2（オンライン資格確認薬歴健診歴取得ツール）](https://github.com/YUKI-ENT/OQSDrug2)で利用するPostgreSQL データベース形式** に変換するためのスクリプト群です。

---

## 使用方法

相互作用相手のコード化と未解決項目の評価には、読み取り専用の `25_resolve_sgml_interactions.py` を利用できます。
実行方法・結果の読み方・別名辞書の更新は [相互作用コード化ガイド](SGML_INTERACTION_APPLICATION_GUIDE.md) を参照してください。
結果はCSV・JSON・SQLiteへ出力し、既存の公開DBを更新しません。

1. このリポジトリをローカル環境にクローンします。
  ```bash
  git clone https://github.com/YUKI-ENT/SGML2SQL.git
  cd SGML2SQL
  ```

2.  **[マイ医薬品サービス](https://push.info.pmda.go.jp/mypage/view/mypage/login.html)**  にアカウントを作り、一括ダウンロードメニューからダウンロードします。
  ![スクリーンショット 2025-11-18 221657](https://github.com/user-attachments/assets/493657f4-b982-4a8a-81fd-6e4ea8ee465c)

`SGML/XML`にチェックを入れ、一括ダウンロードします。約900MBあるので、ダウンロードに時間がかかります。
  ![スクリーンショット 2025-11-18 221842](https://github.com/user-attachments/assets/1c5ab114-ebdd-420b-9780-0d05b1646d22)

3. ダウンロードしたzipファイルを `SGML2SQL/SGML` フォルダにコピーして解凍します。Unzipするとき、Linuxでは `-O cp932`とSJIS指定で解凍します。
  ```bash
  cd SGML
  unzip -O cp932 pmda_all_sgml_xml_20251116.zip
  ```

4. **Python仮想環境のセットアップ**
   - パッケージリストを更新し、venvとpipをインストール(python3、 venvが未導入の場合)
     ```bash
     sudo apt update
     sudo apt install -y python3-venv python3-pip
     ```
   - 仮想環境を作成
     ```
     cd ~/SGML2SQL
     # 仮想環境を作成
     python3 -m venv ./venv
     #アクティベート: 成功すると、(venv) yuki@ai-server:~/SGML2SQL $ のようなプロンプトになります
     source ./venv/bin/activate
     # 依存関係のインストール
     pip install -r requirements.txt
      ```
5. 既存データバックアップ（以前のバージョンの薬剤添付文書データがある場合）
   - `dump_sgml.sh` を編集し、postgreSQLサーバーアドレスやユーザー名を環境に合わせて書き換えてください。その後実行すると`backup/`フォルダに`sgml_yyyymmdd.backup`のようなファイル名でバックアップが作成されます(約230MB) 。このデータファイルはpg_restoreやOQSDrugからリストアできます。
     ```bash
     nano dump_sgml.sh
     bash dump_sgml.sh
     ```

6. **`config.json`の作成編集**
   - 添付の`config.json.sample`を`config.json`としてコピーし、編集します。
   - ` "db": {"host": "localhost" `、`user`、`password`、`DI_folder`あたりを環境に合わせて書き換えてください。
   - LLMの共通設定は `llm_url`、`llm_model`、`llm_api_key_env`、`llm_timeout`、`llm_wait`、`llm_max_retries` です。時間は秒単位です。注意事項だけ別モデルを使う場合は、例えば `"note_llm_model": "claude-haiku-4.5-bedrock"` を追加します。妊婦・授乳婦系は `women_llm_model` で同様に指定できます。ほかの共通設定も同じ接頭辞で上書きできます。
   - `llm_no_thinking_models` に列挙したモデルには、LiteLLM経由の抽出時に `reasoning_effort: none` を送ります。
   - LiteLLMには `https://ai-server:4001/v1/chat/completions` と登録モデル名を指定します。実行環境の `LITELLM_API_KEY` に有効なキーを設定してください。`llm_api_key_env` はその環境変数名です。Ollamaに直接接続する場合は従来どおり `/api/generate` のURLを指定できます。
   - 設定の優先順位は、コマンドライン指定、機能別設定、共通設定、コード既定値の順です。41のブロック最大長は`note_max_block_length`が未指定なら`chunk_length`を使用します。意味ブロック方式では重複チャンクを作らないため、`chunk_overlap`は41系及びwomen系では使用しません。
7. **21_sgml2rawdata.pyの実行**
   - SGMLファイルからSQLサーバーにXMLデータをアップロードします。
    ```bash
    python3 21_sgml2rawdata.py
    ```
    5-10分くらいかかります。エラーやログは`logs/`フォルダに出力されます。成功すると、postgreSQLサーバーに`sgml_rawdata`テーブルが作成されます。

9. **22_build_sgml_interaction.pyの実行**
   - `sgml_rawdata.doc_xml`の原文から薬剤相互作用を再抽出します。`<?enter?>`を改行として保持するため、薬剤名が区切りなしで連結されません。列構成は従来どおりです。
   - 保存済み原文に`<?enter?>`が残っていれば、21番の再取込なしで22番の再実行により修正を反映できます。原文がNULLの行のみ旧`interactions_flat`を使用し、警告を出します。原文から既に改行情報が失われている場合は、元XMLから21番を再実行する必要があります。
   ```bash
    python3 22_build_sgml_interaction.py
    ```
    原文XMLを再解析するため、所要時間は文書数・サイズに依存します。成功すると、`sgml_interaction`テーブルが作成されます。

10. **薬物動態の抽出はnote系へ統合**
    - 旧23・24の試験用パイプラインは廃止しました。薬物動態は後述の41→42→43→44で処理し、`sgml_note`へ公開します。
    - 再検証・CSVレビュー・公開方法は後述のnote手順と [noteアプリケーション利用ガイド](SGML_NOTE_APPLICATION_GUIDE.md) を参照してください。
    - 旧処理のDBテーブル・LLM応答・ログは履歴として残しています。note系への自動移行は行いません。

11. **25_resolve_sgml_interactions.pyによる相互作用相手のコード化（評価用）**
    - 21番で作成した `sgml_rawdata.doc_xml` と薬剤名マスターから相互作用相手を抽出し、名称一致やレビュー済み別名辞書でYJコードへ対応付けます。22番の出力は使用しないため、22番の実行は前提ではありません。
    - `config.json` の `db` と `sgml_table` を使用します。まず100文書で評価結果を作成します。
      ```bash
      python3 25_resolve_sgml_interactions.py build --limit 100 --output-dir logs/interaction_sample_run1
      ```
    - 特定の添付文書だけを確認する場合は、文書番号を指定します。
      ```bash
      python3 25_resolve_sgml_interactions.py build --package-insert-no 5200138C1045_1_08 --output-dir logs/interaction_maou_run1
      ```
    - `--limit` の既定値は100文書、全件は `--limit 0` です。全件実行では原文・結果をメモリーに保持するため、少数文書でメモリーと出力容量を確認してから実行してください。出力先には毎回新しいフォルダーを指定します（既存フォルダーは上書きしません）。
    - 出力先の `report.md` / `summary.json` で集計、`targets.csv` で相手記載と解決状態、`unresolved.csv` で未解決理由、`codes.csv` で対応コードと根拠を確認できます。原文・対応関係は `interactions.sqlite3` にも保存します。
    - レビュー済み別名辞書を更新した後は、保存済み結果からDB接続なしで再解決できます。
      ```bash
      python3 25_resolve_sgml_interactions.py resolve --input-dir logs/interaction_sample_run1 --aliases reviewed_aliases.json --previous logs/interaction_sample_run1 --output-dir logs/interaction_sample_run2
      ```
    - PostgreSQLへの接続は読み取り専用です。既存の `sgml_interaction` 等は更新せず、OQSDrugへの本番連携・PostgreSQLへの公開は未実装です。群の範囲や除外・経路条件など、評価できない記載は未解決として残します。
    - 別名辞書の書式、状態の読み方、全桁YJコードによる双方向照合（`check`）は [相互作用コード化ガイド](SGML_INTERACTION_APPLICATION_GUIDE.md) を参照してください。

12. **汎用 `sgml_note` パイプライン（仮実装）**
    - 公開後のDB構成、アプリ検索、RAG利用及び医療利用上の注意は [`SGML_NOTE_APPLICATION_GUIDE.md`](SGML_NOTE_APPLICATION_GUIDE.md) を参照してください。
    - `sgml_rawdata` 作成後、添付文書を意味ブロックへ差分展開します。XML全体が変更されても、意味ブロックのハッシュが同じならLLM処理は再実行されません。
      ```bash
      python3 41_build_sgml_note_blocks.py
      ```
    - `sgml_note_definitions.json` のテーマ定義を使い、キーワードでLLM投入候補を絞ります。
      ```bash
      python3 42_build_sgml_note_candidates.py
      ```
    - 候補をLLMで抽出します。成功結果は入力ハッシュ、定義版、プロンプト版、モデル名でキャッシュされます。
      ```bash
      python3 43_extract_sgml_notes.py
      ```
    - 原文一致等の検証に成功したファクトだけを `sgml_note` へ公開します。最初は `--dry-run` を推奨します。
      ```bash
      python3 44_publish_sgml_notes.py --dry-run
      python3 44_publish_sgml_notes.py
      ```
    - 初回確認は1添付文書に限定できます。
      ```bash
      python3 41_build_sgml_note_blocks.py --package-insert-no 6149003F2020_3_05
      python3 42_build_sgml_note_candidates.py --package-insert-no 6149003F2020_3_05
      python3 43_extract_sgml_notes.py --package-insert-no 6149003F2020_3_05 --limit 5
      python3 44_publish_sgml_notes.py --package-insert-no 6149003F2020_3_05 --dry-run
      ```
    - 抽出対象を増やす場合は `sgml_note_definitions.json` に `note_type`、候補語、許可する関係、テーマ固有指示を追加します。
    - 相互作用章は既存の `sgml_interaction` を正本とし、既定のノートブロック対象から除外しています。
    - 複数成分・複数経路をまとめた排泄割合は1件の合計値として扱います。同じ根拠文中に1回だけ現れる割合を複数ファクトへ複製した応答は自動検証で拒否します。
    - 中断後は同じコマンドを再実行できます。成功済みの同一文章はハッシュキャッシュから再利用され、LLMには再送信されません。
    - 長時間処理の再開では、既存のreview/errorを飛ばして未処理だけを進められます。後からreview又はerrorだけを個別に再試行できます。
      ```bash
      python3 43_extract_sgml_notes.py --note-type METABOLISM_TRANSPORT --model gemma4:12b --run-status new
      python3 43_extract_sgml_notes.py --note-type METABOLISM_TRANSPORT --model gemma4:12b --run-status review
      python3 43_extract_sgml_notes.py --note-type METABOLISM_TRANSPORT --model gemma4:12b --run-status error
      ```
    - あるモデルでreview/errorになった候補だけを別モデルで救済できます。`--run-status new`を併用すると、cloud側で既に実行済みの候補も再送しません。
      ```bash
      python3 43_extract_sgml_notes.py --note-type METABOLISM_TRANSPORT --model gemma4:31b-cloud --run-status new --source-model gemma4:12b --source-status review error
      ```
      公開時は主モデルを優先し、主モデルにsuccessがない候補だけcloudのsuccessで補完できます。
      ```bash
      python3 44_publish_sgml_notes.py --note-type METABOLISM_TRANSPORT --model gemma4:12b --fallback-model gemma4:31b-cloud --dry-run
      ```
    - 検証規則を改善した場合は、保存済み`raw_response`をLLMへ再送せず再検証できます。最初にdry-runし、結果を確認してから反映します。
      ```bash
      python3 43_5_revalidate_sgml_notes.py --note-type METABOLISM_TRANSPORT --model gemma4:12b --model gemma4:31b-cloud
      python3 43_5_revalidate_sgml_notes.py --note-type METABOLISM_TRANSPORT --model gemma4:12b --model gemma4:31b-cloud --execute
      ```
    - Excel での承認・修正から発行までの短縮コマンドは [43 の手動レビュー](#43-の手動レビュー) を参照してください。
    - 残ったreviewは2つのCSVへ出力し、ケースの`decision/reviewer/review_comment`と、採用するfactの`include`及び内容を編集できます。`--model`の記載順で参照するreview応答を優先します。
      ```bash
      python3 43_6_export_sgml_note_reviews.py --note-type METABOLISM_TRANSPORT --model gemma4:31b-cloud --model gemma4:12b --output-dir ./manual_review/metabolism
      ```
    - 編集後は必ずdry-runで原文一致等を再検証し、問題がなければ`human-review`として反映します。元のLLM runは変更しません。
      ```bash
      python3 43_7_import_sgml_note_reviews.py --cases ./manual_review/metabolism/sgml_note_review_cases.csv --facts ./manual_review/metabolism/sgml_note_review_facts.csv
      python3 43_7_import_sgml_note_reviews.py --cases ./manual_review/metabolism/sgml_note_review_cases.csv --facts ./manual_review/metabolism/sgml_note_review_facts.csv --execute
      ```
      公開時は手動判断を最優先にします。`EXCLUDE`はsuccessかつfactなしとして、下位モデルのfactも公開対象から除外します。
      ```bash
      python3 44_publish_sgml_notes.py --note-type METABOLISM_TRANSPORT --model human-review --fallback-model gemma4:12b --fallback-model gemma4:31b-cloud --dry-run
      ```
    - 41～43の結果を完全初期化する場合は、最初に対象件数を確認してから実行します。
      ```bash
      python3 40_reset_sgml_notes.py
      python3 40_reset_sgml_notes.py --execute
      ```
      44で公開した `sgml_note` も含める場合は `--include-published --execute` を指定します。

13. **妊婦・授乳の全文表現とアプリ向け判定（31–35系）**
    - 既存の `31_rawdata2women.py` / `32_label_women_risk.py` は旧方式として残しています。
    - 関連章を差分管理可能なblockへ抽出します。章がない場合も `SECTION_ABSENT` 判定用の状態を保存します。
      ```bash
      python3 31_build_sgml_women_blocks.py
      ```
    - block内の全文を文単位で保存し、明示的な定型表現だけをルール分類します。
      ```bash
      python3 32_build_sgml_women_candidates.py
      ```
    - 既存分類へ入らない推奨表現だけをLLMへ送り、分類不能なら `UNCLASSIFIABLE` のまま残します。
      ```bash
      python3 33_extract_sgml_women.py --limit 100
      ```
    - ローカルモデルのreview/errorだけを別モデルで救済できます。`--run-status new`により、救済モデル側で既に処理済みの解析は再送しません。
      ```bash
      python3 33_extract_sgml_women.py --model gemma4:31b-cloud --source-model gemma4:12b --source-status review error --run-status new
      ```
    - 検証規則を改善した場合は、保存済み応答をLLMへ再送せず再検証できます。既定ではreview/errorが対象です。最初にdry-runし、問題なければ反映します。
      ```bash
      python3 33_5_revalidate_sgml_women.py --model gemma4:31b-cloud
      python3 33_5_revalidate_sgml_women.py --model gemma4:31b-cloud --execute
      ```
    - `sgml_women_statement`へ全表現を、`sgml_women_summary`へアプリ用の代表判定を公開します。
    - 公開後のDB構成、表示色、検索SQL、RAG利用及び医療利用上の注意は [`SGML_WOMEN_APPLICATION_GUIDE.md`](SGML_WOMEN_APPLICATION_GUIDE.md) を参照してください。
      ```bash
      python3 34_publish_sgml_women.py --model gemma4:12b --fallback-model gemma4:31b-cloud --dry-run
      python3 34_publish_sgml_women.py --model gemma4:12b --fallback-model gemma4:31b-cloud
      ```
    - `display_level` は `RED`（禁忌・回避）、`YELLOW`（条件付き・判定不能）、`BLUE`（明示的に使用可能）、`GRAY`（記載なし）です。無記載を安全とは扱いません。
    - 分類ルールだけを更新した場合は31と33を再実行せず、32で再分類して34で再公開します。ブロック抽出版、ルール版、LLM定義版を分離しているため、保存済みLLM成功結果は文ハッシュで再利用されます。
      ```bash
      python3 32_build_sgml_women_candidates.py
      python3 34_publish_sgml_women.py --model gemma4:12b --fallback-model gemma4:31b-cloud --dry-run
      python3 34_publish_sgml_women.py --model gemma4:12b --fallback-model gemma4:31b-cloud
      ```
    - 中間テーブルのリセットは次の通りです。公開結果も消す場合だけ `--include-published` を付けます。
      ```bash
      python3 35_reset_sgml_women.py
      python3 35_reset_sgml_women.py --execute
      python3 35_reset_sgml_women.py --include-published --execute
      ```

### 43・44の文書更新日による対象制限

43は文書・note_type単位のCSV更新日を `sgml_note_update_state` に保存し、更新・新規・処理待ちの文書だけを対象にします。未更新文書はモデルやプロンプトを変更しても再送信しません。更新日不明は対象に含めます。日付による選択を先に行い、その範囲で `--run-status`、`--source-model`、成功キャッシュの判定を適用します。同じ解析ハッシュは、要確認・失敗でも1回の実行につき1候補分だけ処理します（候補内の再試行は別です）。

初回移行時は `config.json` の `note_baseline_download_date` に前回配布日（例: `"2026-08-17"`）を指定します。`sgml_update_lookback_months`（既定1）の猶予を適用します。未指定なら初回は全件が候補です。初回に除外した文書は既存公開データを保持し、未処理分を補完しません。以降は保存したCSV更新日と比較し、新規文書も対象にします。

```bash
python3 43_extract_sgml_notes.py --model gemma4:31b-cloud --dry-run
python3 43_extract_sgml_notes.py --model gemma4:31b-cloud
python3 44_publish_sgml_notes.py --model gemma4:31b-cloud --dry-run
python3 44_publish_sgml_notes.py --model gemma4:31b-cloud
```

43の `--dry-run` はDBを更新せず送信予定件数を表示します。43の中断、`--limit`、要確認・エラーで処理待ち状態は消えません。44は同じ更新対象だけを公開し、未更新文書の既存ノートを保持します。文書・テーマ単位で全候補が成功して公開されたときに処理済みとします。`--publish-partial` でも未完了グループは処理待ちのままです。再検証・レビューで修正した結果も44で公開します。公開後に未更新文書を意図的に再解析する場合は43の `--package-insert-no ... --force` を使います。

Ctrl+Zで止めたプロセスは古いコードを読み込んだままです。`fg`/`bg`で継続せず、`jobs -l`で対象を確認して終了させてから43を新しく起動してください。21・41・42が完了していれば再実行は不要です。

### LLM処理共通の更新日判定（31→33、41→43）

`21_sgml2rawdata.py` は `DI_folder` 内、またはその親フォルダの `ファイルリスト.csv` を読み、XMLと一緒に `source_update_date`（添付文書更新日）と `source_download_date`（`pmda_all_sgml_xml_YYYYMMDD` の日付）を保存します。CSVを別の場所に置く場合は `sgml_file_list` でパスを指定できます。相対パスは既存の `DI_folder` と同じく実行時のカレントフォルダ基準です。

アプリが参照する `updated_at` は従来どおりDB取込時刻です。`prepared_ym` も変更しません。抽出処理はCSVを直接読み直さず、取込済みXMLと同時に保存した日付を参照するため、別の配布回のCSVを誤って比較することはありません。

更新判定の設定（省略時も以下が既定値）:

```json
"sgml_use_file_list_dates": true,
"sgml_update_lookback_months": 1
```

- 前回正常に抽出したCSV更新日と同じなら、文書の再抽出を省略します。
- 前回CSV更新日が未保存で、前回入力のダウンロード日が分かる場合は、その**1暦月前以降（当日を含む）**を更新候補にします。月末は対象月の末日に丸めます。
- 新規、前回失敗、日付不明、抽出設定・抽出器の版変更、ブロック欠落、古い配布物への切替、`--force` は再抽出します。CSV欠落や対応行・日付が不明の場合は既存のハッシュ判定に戻ります。
- 更新候補でも、文章ハッシュが同じなら33・43の保存済み成功結果を再利用します。33では未処理・失敗・要確認のLLM処理は更新日で除外せず、モデルやプロンプトの変更も従来どおり扱います。43には上記の独立した文書更新日制限が適用されます。

成功時の比較基準は、各ブロックテーブル名に `_source_state` を付けた永続テーブルに保存します。一時ファイルは使いません。ブロックの更新と基準日の保存は同じトランザクションで確定します。

**既存環境からの移行:** 実行中の33・43が終わってから、次の21による再取込の前に、現在のrawdataに対して31・41を実行すると、旧データの比較基準を保存できます（これら2本はLLMを呼びません）。旧rawdataでは `raw_xml_path` に含まれる配布フォルダの日付を利用し、`updated_at` をダウンロード日の代わりにはしません。基準を保存せず新データへ入れ替えた場合、初回は安全のため再抽出し、既存LLMキャッシュを利用します。

次回以降は、`DI_folder` を今回の配布フォルダへ変更し、21→31→32→33→34、21→41→42→43→44の順に実行します。CSVの日付は日単位なので、同日中の差し替えは日付一致だけでは検出できません。必要時は31・41の `--force`、または `sgml_use_file_list_dates: false` で再抽出できます。1か月の猶予も、それを超える公開遅延を保証するものではありません。

### 43 の手動レビュー

リポジトリ直下で通常どおり `python3 43_extract_sgml_notes.py` を実行します。テーマを限定するときは `--note-type METABOLISM_TRANSPORT` のように指定します。

`config.json` の `note_cloud_model` に救済モデル名（例：`claude-haiku-4.5-bedrock`）を設定すると、ローカルの未処理候補を処理し、review/error のうちクラウド未処理のものを自動で救済します。現在の処理範囲で両モデルとも未解決のケースだけをテーマ別に CSV 出力します。既に救済済みなら保存済みの結果を使います。

`note_cloud_model` が空または未設定の場合は単一モデル処理です。`--model`、`--source-model`、`--run-status`、`--force`、`--limit`、`--single-stage` を指定した場合も単一段階の実行になります。

端末に表示された **判定表** と **修正表** を Excel で開いてください。判定表は1候補1行、修正表は同じ候補でも fact ごとに複数行あります。各回のファイルは別フォルダに保存します。

- 採用する場合は判定表の decision を APPROVE にして reviewer を記入し、修正表で同じ analysis_hash の採用行を include=TRUE にします。evidence_text は原文から転記します。
- 除外する場合は判定表に EXCLUDE、reviewer、review_comment（理由）を記入します。
- Excel では「データ → テキストまたは CSV から」で全列を文字列として読み込み、各表を「CSV UTF-8（コンマ区切り）」で元の名前に保存します。

編集後は端末に出た **検証・取込・発行用の1行をそのままコピー**してください。全件を検証し、取込に成功すると発行に進みます。保留や検証エラーがあれば CSV を修正して同じコマンドを再実行できます。
