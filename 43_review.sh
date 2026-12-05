#!/usr/bin/env bash
set -eu
usage() {
  cat <<'HELP'
使い方: bash 43_review.sh [run|export|finish|local|cloud|check|import|preview|publish]
NOTE_TYPE, LOCAL_MODEL, CLOUD_MODEL, REVIEW_DIR, CONFIG, PROMPT_VERSION を環境変数で指定できます。
local は未処理を抽出、cloud はローカルの review/error のうち cloud 未処理分を救済します。
export 後の Excel 編集方法は README.md の「43 の手動レビュー」を参照してください。
HELP
}
stage=${1:-run}
note=${NOTE_TYPE:-METABOLISM_TRANSPORT}
local_model=${LOCAL_MODEL:-gemma4:12b}
cloud_model=${CLOUD_MODEL:-claude-haiku-4.5-bedrock}
folder=${REVIEW_DIR:-manual_review/$note}
common=(--config "${CONFIG:-config.json}")
scope=(--note-type "$note")
if [[ -n ${PROMPT_VERSION:-} ]]; then scope+=(--prompt-version "$PROMPT_VERSION"); fi
csv=(--cases "$folder/sgml_note_review_cases.csv" --facts "$folder/sgml_note_review_facts.csv")
# Print a pasteable command that also works in a fresh shell.
next_command() {
  printf '  cd %q && env NOTE_TYPE=%q LOCAL_MODEL=%q CLOUD_MODEL=%q CONFIG=%q PROMPT_VERSION=%q REVIEW_DIR=%q bash 43_review.sh %q\n'     "$PWD" "$note" "$local_model" "$cloud_model" "${CONFIG:-config.json}" "${PROMPT_VERSION:-}" "$folder" "$1"
}
case "$stage" in
  run)
    bash "$0" local
    bash "$0" cloud
    exec bash "$0" export ;;
  local|cloud)
    model=$local_model
    source_args=()
    if [[ $stage == cloud ]]; then
      model=$cloud_model
      source_args=(--source-model "$local_model" --source-status review error)
    fi
    exec python3 43_extract_sgml_notes.py "${common[@]}" "${scope[@]}" --model "$model" --run-status new "${source_args[@]}" ;;
  export)
    mkdir -p "$folder"
    folder=$(mktemp -d "$folder/review-XXXXXXXX")
    python3 43_6_export_sgml_note_reviews.py "${common[@]}" "${scope[@]}" --model "$cloud_model" --model "$local_model" --after-rescue --output-dir "$folder"
    if [[ -f "$folder/sgml_note_review_cases.csv" ]]; then
      printf '① Excelで開く判定表: %s/%s\n' "$(realpath "$folder")" sgml_note_review_cases.csv
      echo 'block_text（原文）とvalidation_errorsを確認。採用はdecision=APPROVEとreviewer、除外はEXCLUDEとreviewer・review_commentを記入。'
      printf '② Excelで開く修正表: %s/%s\n' "$(realpath "$folder")" sgml_note_review_facts.csv
      echo '①と同じanalysis_hashの採用行だけinclude=TRUE。必要な値を直し、evidence_textは原文から転記。'
      echo 'Excelの「データ → テキストまたはCSVから」で全列を文字列として読み込み、各表を元の名前でCSV UTF-8（コンマ区切り）に保存してください。'
      echo '③ 編集後、次の1行をコピーして検証・取込・発行してください。'
      next_command finish
    else
      rmdir "$folder"
      echo '公開対象を確認するコマンド'
      next_command preview
      echo '確認後に発行するコマンド'
      next_command publish
    fi ;;
  finish)
    python3 43_7_import_sgml_note_reviews.py "${common[@]}" "${csv[@]}" --require-complete --execute
    exec bash "$0" publish ;;
  check|import)
    flags=()
    if [[ $stage == import ]]; then flags+=(--execute); fi
    exec python3 43_7_import_sgml_note_reviews.py "${common[@]}" "${csv[@]}" "${flags[@]}" ;;
  preview|publish)
    flags=()
    if [[ $stage == preview ]]; then flags+=(--dry-run); fi
    exec python3 44_publish_sgml_notes.py "${common[@]}" "${scope[@]}" --model human-review --fallback-model "$local_model" --fallback-model "$cloud_model" "${flags[@]}" ;;
  help|-h|--help) usage ;;
  *) usage >&2; exit 2 ;;
esac
