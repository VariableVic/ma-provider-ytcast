#!/bin/sh
# Runs in_music_assistant.py in a throwaway Music Assistant container (its own network, so your
# house does not see it). Needs docker and ytcast/bin/ytcast-linux-<arch>.
set -e
cd "$(dirname "$0")/.."
docker run --rm -v "$PWD":/w:ro --entrypoint sh "${1:-ghcr.io/music-assistant/server:latest}" -c '
  P=$(python -c "import music_assistant, os; print(os.path.dirname(music_assistant.__file__))")
  mkdir /tmp/ma && cp -r $P /tmp/ma/ && cp -r /w/ytcast /tmp/ma/music_assistant/providers/ytcast
  cd /tmp/ma && PYTHONPATH=/tmp/ma python /w/tests/in_music_assistant.py'
