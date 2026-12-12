# README recording

`docs/img/kaf-demo.gif` and the screenshots in `docs/img/` come from a real `kaf` session in the
`foot` terminal on a headless Wayland display (sway), recorded with `wf-recorder` and converted with
`ffmpeg`. Nothing is simulated: `demo.sh` types the commands and runs them, `keys.sh` sends the
`kaf ui` keystrokes with `wtype`.

1. A scratch cluster: `docker run -d -p 29092:29092 -p 28081:28081 redpandadata/redpanda redpanda start --mode dev-container --smp 1 --kafka-addr PLAINTEXT://0.0.0.0:29092 --advertise-kafka-addr PLAINTEXT://localhost:29092 --schema-registry-addr 0.0.0.0:28081`
2. `KAF_BROKERS=localhost:29092 KAF_SCHEMA_REGISTRY=http://localhost:28081 scripts/demo/seed.sh`
3. Run `demo.sh` with the same variables in a 1100x660 px terminal and record that region.
4. `ffmpeg -i rec.mp4 -vf "setpts=PTS/1.25,fps=12,scale=900:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=64:stats_mode=diff[p];[b][p]paletteuse=dither=none:diff_mode=rectangle" kaf-demo.gif`
