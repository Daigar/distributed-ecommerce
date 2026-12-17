-- Tabel Customers (Akan di-shard secara horizontal berdasarkan id % SHARD_COUNT)
CREATE TABLE IF NOT EXISTS customers (
    id INT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(100) NOT NULL,
    city VARCHAR(50) NOT NULL
);

-- Tabel Orders (Co-located shard bersama customers berdasarkan customer_id % SHARD_COUNT)
CREATE TABLE IF NOT EXISTS orders (
    id VARCHAR(50) PRIMARY KEY,
    customer_id INT NOT NULL,
    product_id INT NOT NULL,
    quantity INT NOT NULL,
    total_price NUMERIC(12, 2) NOT NULL,
    status VARCHAR(30) DEFAULT 'COMPLETED',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabel Products (Direplikasi penuh / Full Replication ke semua shard)
CREATE TABLE IF NOT EXISTS products (
    id INT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    price NUMERIC(12, 2) NOT NULL,
    stock INT NOT NULL
);

-- Seed Data Produk (Direplikasi identik di semua shard)
INSERT INTO products (id, name, price, stock) VALUES
(1, 'Laptop Ultrabook Pro', 12500000, 50),
(2, 'Mechanical Keyboard RGB', 850000, 100),
(3, 'Wireless Ergonomic Mouse', 450000, 120),
(4, 'Monitor IPS 27 Inch', 3200000, 40),
(5, 'USB-C Docking Station', 650000, 80)
ON CONFLICT (id) DO NOTHING;

-- Seed Data Customers (Setiap shard menyimpan semua kandidat awal lalu dibersihkan/di-route oleh aplikasi,
-- atau kita isi data sesuai modulo agar konsisten sejak awal)
INSERT INTO customers (id, name, email, city) VALUES
(1, 'Andi Pratama', 'andi@mail.com', 'Jakarta'),
(2, 'Budi Santoso', 'budi@mail.com', 'Bandung'),
(3, 'Citra Lestari', 'citra@mail.com', 'Surabaya'),
(4, 'Dewi Anggraini', 'dewi@mail.com', 'Sukabumi'),
(5, 'Eko Saputra', 'eko@mail.com', 'Yogyakarta'),
(6, 'Fajar Nugraha', 'fajar@mail.com', 'Semarang'),
(7, 'Gita Permata', 'gita@mail.com', 'Bogor'),
(8, 'Hendra Wijaya', 'hendra@mail.com', 'Medan'),
(9, 'Indah Kusuma', 'indah@mail.com', 'Malang')
ON CONFLICT (id) DO NOTHING;

-- Seed Data Orders Awal
INSERT INTO orders (id, customer_id, product_id, quantity, total_price, status) VALUES
('ORD-INIT-1', 1, 2, 1, 850000, 'COMPLETED'),
('ORD-INIT-2', 2, 3, 2, 900000, 'COMPLETED'),
('ORD-INIT-3', 3, 1, 1, 12500000, 'COMPLETED'),
('ORD-INIT-7', 7, 4, 1, 3200000, 'COMPLETED')
ON CONFLICT (id) DO NOTHING;