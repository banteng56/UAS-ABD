import sys

state_sekarang = None
total = 0

for baris in sys.stdin:
    bagian = baris.strip().split("\t")
    if len(bagian) != 2:
        continue
    state = bagian[0]
    jumlah = int(bagian[1])
    if state == state_sekarang:
        total = total + jumlah
    else:
        if state_sekarang is not None:
            print(f"{state_sekarang}\t{total}")
        state_sekarang = state
        total = jumlah

if state_sekarang is not None:
    print(f"{state_sekarang}\t{total}")
