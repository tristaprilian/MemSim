import os
import time
import copy
import multiprocessing as mp


# ==============================================================================
# 1. ALGORITMA CONTIGUOUS MEMORY ALLOCATION (FIRST FIT, BEST FIT, WORST FIT)
# ==============================================================================

def allocate_first_fit(blocks, process_queue):
    """
    Algoritma First Fit:
    Mengalokasikan proses ke blok memori bebas PERTAMA yang ukurannya mencukupi.
    """
    mem_blocks = copy.deepcopy(blocks)
    unallocated = []

    for proc in process_queue:
        allocated = False
        for block in mem_blocks:
            if not block["is_allocated"] and block["size"] >= proc["size"]:
                block["is_allocated"] = True
                block["process_id"] = proc["pid"]
                block["process_size"] = proc["size"]
                block["internal_frag"] = block["size"] - proc["size"]
                allocated = True
                break
        if not allocated:
            unallocated.append(proc)

    return mem_blocks, unallocated


def allocate_best_fit(blocks, process_queue):
    """
    Algoritma Best Fit:
    Mencari seluruh blok bebas yang cukup, lalu memilih blok dengan sisa ruang
    PALING KECIL (paling pas dengan ukuran proses).
    """
    mem_blocks = copy.deepcopy(blocks)
    unallocated = []

    for proc in process_queue:
        best_idx = -1
        for i, block in enumerate(mem_blocks):
            if not block["is_allocated"] and block["size"] >= proc["size"]:
                if best_idx == -1 or block["size"] < mem_blocks[best_idx]["size"]:
                    best_idx = i

        if best_idx != -1:
            mem_blocks[best_idx]["is_allocated"] = True
            mem_blocks[best_idx]["process_id"] = proc["pid"]
            mem_blocks[best_idx]["process_size"] = proc["size"]
            mem_blocks[best_idx]["internal_frag"] = mem_blocks[best_idx]["size"] - proc["size"]
        else:
            unallocated.append(proc)

    return mem_blocks, unallocated


def allocate_worst_fit(blocks, process_queue):
    """
    Algoritma Worst Fit:
    Mencari seluruh blok bebas yang cukup, lalu memilih blok dengan ukuran
    PALING BESAR dengan tujuan menyisakan lubang besar bagi proses lain.
    """
    mem_blocks = copy.deepcopy(blocks)
    unallocated = []

    for proc in process_queue:
        worst_idx = -1
        for i, block in enumerate(mem_blocks):
            if not block["is_allocated"] and block["size"] >= proc["size"]:
                if worst_idx == -1 or block["size"] > mem_blocks[worst_idx]["size"]:
                    worst_idx = i

        if worst_idx != -1:
            mem_blocks[worst_idx]["is_allocated"] = True
            mem_blocks[worst_idx]["process_id"] = proc["pid"]
            mem_blocks[worst_idx]["process_size"] = proc["size"]
            mem_blocks[worst_idx]["internal_frag"] = mem_blocks[worst_idx]["size"] - proc["size"]
        else:
            unallocated.append(proc)

    return mem_blocks, unallocated


# ==============================================================================
# 2. WORKER CHILD PROCESS & IPC VIA PIPE
# ==============================================================================

def child_worker(algorithm_name, blocks, process_queue, conn):
    """
    Fungsi yang dijalankan oleh masing-masing Child Process hasil fork/spawn.
    Menghitung alokasi memori, fragmentasi, lalu mengirim hasilnya ke Parent via Pipe.
    """
    start_time = time.perf_counter()
    child_pid = os.getpid()
    parent_pid = os.getppid()

    if algorithm_name == "First Fit":
        result_blocks, unallocated = allocate_first_fit(blocks, process_queue)
    elif algorithm_name == "Best Fit":
        result_blocks, unallocated = allocate_best_fit(blocks, process_queue)
    elif algorithm_name == "Worst Fit":
        result_blocks, unallocated = allocate_worst_fit(blocks, process_queue)
    else:
        raise ValueError("Algoritma tidak dikenal")

    # Hitung Internal Fragmentation (sisa ruang di dalam blok yang sudah teralokasi)
    total_internal_frag = sum(
        b["internal_frag"] for b in result_blocks if b["is_allocated"]
    )

    # Hitung Total Free Memory (blok yang tidak teralokasi sama sekali)
    total_free_memory = sum(
        b["size"] for b in result_blocks if not b["is_allocated"]
    )

    # Hitung External Fragmentation:
    # Terjadi ketika ada proses gagal masuk padahal total free memory sebenarnya cukup,
    # namun terpecah-pecah di beberapa blok terpisah.
    total_unallocated_size = sum(p["size"] for p in unallocated)
    if len(unallocated) > 0 and total_free_memory >= min(p["size"] for p in unallocated):
        external_frag = total_free_memory
    else:
        external_frag = 0

    exec_time_ms = (time.perf_counter() - start_time) * 1000

    # Paket data hasil simulasi untuk dikirim melalui IPC Pipe
    payload = {
        "algorithm": algorithm_name,
        "child_pid": child_pid,
        "parent_pid": parent_pid,
        "blocks": result_blocks,
        "unallocated": unallocated,
        "allocated_count": len(process_queue) - len(unallocated),
        "total_processes": len(process_queue),
        "internal_frag": total_internal_frag,
        "external_frag": external_frag,
        "free_memory": total_free_memory,
        "exec_time_ms": exec_time_ms,
    }

    # Kirim data ke Parent Process melalui Pipe dan tutup koneksi
    conn.send(payload)
    conn.close()


# ==============================================================================
# 3. VISUALISASI ASCII & TAMPILAN CLI
# ==============================================================================

def print_header():
    print("=" * 78)
    print("   MemSim - CONTIGUOUS MEMORY ALLOCATION SIMULATOR (OS PROJECT)   ")
    print("   Konsep OS: Parent-Child Process, IPC Pipe, Dynamic Allocation   ")
    print("=" * 78)


def visualize_memory_ascii(title, blocks):
    """Menampilkan kondisi blok memori dalam bentuk diagram batang ASCII."""
    print(f"\n[{title}]")
    bar_top = "+"
    bar_mid = "|"
    bar_bot = "+"
    bar_info = " "

    for b in blocks:
        width = max(14, len(f"Block {b['id']} ({b['size']}KB)") + 2)
        bar_top += "-" * width + "+"
        bar_bot += "-" * width + "+"

        if b["is_allocated"]:
            status_text = f"{b['process_id']} ({b['process_size']}KB)"
            frag_text = f"B{b['id']}:{b['size']}K (Sisa:{b['internal_frag']}K)"
        else:
            status_text = "FREE"
            frag_text = f"B{b['id']}:{b['size']}KB"

        bar_mid += status_text.center(width) + "|"
        bar_info += frag_text.center(width + 1)

    print(bar_top)
    print(bar_mid)
    print(bar_bot)
    print(bar_info)


def run_parallel_simulation(initial_blocks, active_processes):
    """
    Parent Process membuat 3 Child Process secara paralel (masing-masing algoritma)
    dan mengumpulkan hasilnya menggunakan IPC Pipe.
    """
    if not active_processes:
        print("\n[!] Antrean proses masih kosong. Tambahkan proses terlebih dahulu!")
        return

    print(f"\n[PARENT PROCESS PID: {os.getpid()}] Memulai fork/spawn 3 Child Process...")
    visualize_memory_ascii("KONDISI AWAL MEMORI (SEBELUM ALOKASI)", initial_blocks)

    algorithms = ["First Fit", "Best Fit", "Worst Fit"]
    processes = []
    parent_conns = []

    # 1. Buat Pipe & Spawn 3 Child Process
    for algo in algorithms:
        parent_conn, child_conn = mp.Pipe()
        p = mp.Process(
            target=child_worker,
            args=(algo, initial_blocks, active_processes, child_conn),
        )
        processes.append(p)
        parent_conns.append(parent_conn)
        p.start()
        child_conn.close()  # Tutup ujung pipe milik child di parent

    # 2. Terima hasil komunikasi IPC dari masing-masing Child Process
    results = []
    for conn in parent_conns:
        data = conn.recv()
        results.append(data)
        conn.close()

    # 3. Tunggu semua Child Process selesai (prevent zombie process)
    for p in processes:
        p.join()

    # 4. Tampilkan visualisasi masing-masing hasil algoritma
    for res in results:
        print("\n" + "-" * 78)
        print(
            f"HASIL ALGORITMA: {res['algorithm'].upper()} "
            f"(Dijalankan oleh Child PID: {res['child_pid']} | Parent PID: {res['parent_pid']})"
        )
        visualize_memory_ascii(f"PETA MEMORI SESUDAH {res['algorithm'].upper()}", res["blocks"])

        if res["unallocated"]:
            gagal_str = ", ".join(f"{p['pid']} ({p['size']}KB)" for p in res["unallocated"])
            print(f"Status Proses Gagal Masuk : {gagal_str}")
        else:
            print("Status Proses Gagal Masuk : Tidak ada (Semua proses berhasil dialokasikan)")

        print(f"Total Internal Fragmentation : {res['internal_frag']} KB")
        print(f"Total External Fragmentation : {res['external_frag']} KB")

    # 5. Tabel Perbandingan Akhir
    print("\n" + "=" * 78)
    print("                   TABEL PERBANDINGAN PERFORMA ALGORITMA")
    print("=" * 78)
    print(
        f"{'Algoritma':<13} | {'Child PID':<10} | {'Teralokasi':<11} | "
        f"{'Int. Frag':<11} | {'Ext. Frag':<11} | {'Waktu (ms)':<10}"
    )
    print("-" * 78)
    for res in results:
        alokasi_str = f"{res['allocated_count']}/{res['total_processes']} Proses"
        print(
            f"{res['algorithm']:<13} | {res['child_pid']:<10} | {alokasi_str:<11} | "
            f"{res['internal_frag']:<8} KB | {res['external_frag']:<8} KB | {res['exec_time_ms']:<10.4f}"
        )
    print("=" * 78)


# ==============================================================================
# 4. MENU UTAMA & MANAJEMEN PROSES DINAMIS
# ==============================================================================

def create_block(block_id, size):
    return {
        "id": block_id,
        "size": size,
        "is_allocated": False,
        "process_id": None,
        "process_size": 0,
        "internal_frag": 0,
    }


def main():
    # Konfigurasi default awal (bisa diubah user kapan saja)
    memory_blocks = [
        create_block(1, 100),
        create_block(2, 500),
        create_block(3, 200),
        create_block(4, 300),
        create_block(5, 600),
    ]

    process_list = [
        {"pid": "P1", "size": 212},
        {"pid": "P2", "size": 417},
        {"pid": "P3", "size": 112},
        {"pid": "P4", "size": 426},
    ]

    while True:
        print("\n")
        print_header()
        blok_str = [f"B{b['id']}:{b['size']}KB" for b in memory_blocks]
        proses_str = [f"{p['pid']}:{p['size']}KB" for p in process_list]
        print(f"Blok Memori Saat Ini : {blok_str}")
        print(f"Daftar Proses Aktif  : {proses_str}")
        print("-" * 78)
        print("1. Atur Ulang Daftar Blok Memori (Input Manual)")
        print("2. Tambah Proses Baru (Dynamic Process Creation)")
        print("3. Matikan / Hapus Proses (Terminate Process / Deallocate)")
        print("4. Jalankan Simulasi Paralel (Fork 3 Child Process + IPC Pipe)")
        print("5. Reset ke Data Studi Kasus Default")
        print("0. Keluar")
        print("-" * 78)

        choice = input("Pilih menu [0-5]: ").strip()

        if choice == "1":
            try:
                raw = input("Masukkan ukuran blok memori dipisah spasi (contoh: 100 500 200 300 600): ")
                sizes = [int(x) for x in raw.split() if int(x) > 0]
                if not sizes:
                    print("[!] Input tidak valid. Masukkan minimal 1 angka positif.")
                    continue
                memory_blocks = [create_block(i + 1, s) for i, s in enumerate(sizes)]
                print("[+] Daftar blok memori berhasil diperbarui!")
            except ValueError:
                print("[!] Error: Pastikan hanya memasukkan angka bulat.")

        elif choice == "2":
            pid = input("Masukkan Nama/ID Proses (contoh: P5): ").strip().upper()
            if any(p["pid"] == pid for p in process_list):
                print(f"[!] Proses {pid} sudah ada dalam daftar!")
                continue
            try:
                size = int(input(f"Masukkan ukuran memori untuk {pid} (dalam KB): "))
                if size <= 0:
                    print("[!] Ukuran proses harus lebih dari 0 KB.")
                    continue
                process_list.append({"pid": pid, "size": size})
                print(f"[+] Proses {pid} ({size} KB) berhasil dibuat dan masuk antrean!")
            except ValueError:
                print("[!] Error: Ukuran memori harus berupa angka.")

        elif choice == "3":
            if not process_list:
                print("[!] Tidak ada proses aktif yang bisa dimatikan.")
                continue
            pid = input("Masukkan Nama/ID Proses yang akan dimatikan (contoh: P2): ").strip().upper()
            before_len = len(process_list)
            process_list = [p for p in process_list if p["pid"] != pid]
            if len(process_list) < before_len:
                print(f"[-] Proses {pid} telah dimatikan (terminated) dan memorinya dibebaskan!")
            else:
                print(f"[!] Proses {pid} tidak ditemukan.")

        elif choice == "4":
            run_parallel_simulation(memory_blocks, process_list)
            input("\nTekan ENTER untuk kembali ke menu...")

        elif choice == "5":
            memory_blocks = [
                create_block(1, 100),
                create_block(2, 500),
                create_block(3, 200),
                create_block(4, 300),
                create_block(5, 600),
            ]
            process_list = [
                {"pid": "P1", "size": 212},
                {"pid": "P2", "size": 417},
                {"pid": "P3", "size": 112},
                {"pid": "P4", "size": 426},
            ]
            print("[+] Data berhasil di-reset ke studi kasus default!")

        elif choice == "0":
            print("Keluar dari MemSim. Terima kasih!")
            break
        else:
            print("[!] Pilihan tidak valid, silakan pilih 0-5.")


if __name__ == "__main__":
    # Wajib untuk keamanan multiprocessing pada sistem operasi Windows
    mp.freeze_support()
    main()