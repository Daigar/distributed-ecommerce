# Sistem E-Commerce Berbasis Database Terdistribusi

Aplikasi web backend e-commerce menggunakan Node.js (Express) dan 3 node database PostgreSQL yang dijalankan dengan Docker Compose.

## Arsitektur & Strategi Fragmentasi
1. **Tabel `customers` & `orders` (Horizontal Sharding / Co-located):** Dipetakan menggunakan fungsi modulo `customer_id % SHARD_COUNT` ke 3 shard (`shard1`, `shard2`, `shard3`).
2. **Tabel `products` (Full Replication):** Direplikasi penuh di seluruh shard untuk mempercepat pembacaan katalog (*read-heavy*) dan menjamin *high availability* (failover otomatis).

## Cara Menjalankan
1. Jalankan seluruh container (1 App + 3 Shard):
   ```bash
   docker compose up -d --build