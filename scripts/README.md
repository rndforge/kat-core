# Scripts

## rtl433_models.py

Lists the device models rtl_433 can print for pulse data (the only input KAT gives it), from an rtl_433
source tree: every `model` string in a `src/devices/*.c` file with a registered OOK decoder that is enabled
by default. `src/classify/mapping.rs` gives each of them a class, and a test checks that the table and the
list name the same models. Stops with an error if a decoder names its model in a way the script cannot read.

```bash
python3 -I scripts/rtl433_models.py ../rtl_433-25.12 > testdata/rtl433/ook-models-25.12.txt
```

Run it for a new rtl_433 release, then class the models that are new (and look again at changed decoders)
before raising `TABLE_VERSION` in `mapping.rs`.
