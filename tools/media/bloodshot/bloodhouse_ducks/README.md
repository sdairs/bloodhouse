# BloodHouse Ducks (`bloodhouse_ducks`)

An 11.5-second 1997 Hexen II (Blackmarsh Courtyard)–style boss fight between **1 Horse-Sized Duck** and **100 Tiny Ducks**, authored in pure Blood and rendered natively at `1280×720` with [Bloodshot](https://github.com/anomalyco/bloodshot) (articulated Boss Duck with walking stride, roar, stomp-slam knockback, lunge-peck, sculpted avian wings, procedural stormy HDR sky, Voronoi slate cobblestones & castle masonry with 16-bit normal maps, stained-glass cathedral facade, lava grate, cathedral war drums & brass via `Ensemble`, and custom formant-synthesized duck quacks).

## Render with Bloodshot

Copy this folder into a checked-out `anomalyco/bloodshot` repository at `src/examples/flagship/bloodhouse_ducks/`:

```bash
cd /path/to/bloodshot
./scripts/bloodshot setup
./scripts/bloodshot verify bloodhouse_ducks
./scripts/bloodshot render bloodhouse_ducks target/bloodhouse_ducks.mp4 --preset print
```

On headless Linux VMs with software Vulkan (`llvmpipe`), run with `VK_LOADER_DRIVERS_DISABLE= BLOODSHOT_TRACE=cpu`.
