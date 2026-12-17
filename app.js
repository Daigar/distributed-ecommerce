const express = require('express');
const { Pool } = require('pg');

const app = express();
app.use(express.json());

// Konfigurasi jumlah shard aktif (1, 2, atau 3) untuk memudahkan benchmark soal no. 10
const SHARD_COUNT = parseInt(process.env.SHARD_COUNT || '3', 10);

// Daftar koneksi ke 3 node database shard
const ALL_SHARDS = [
  {
    name: 'shard1',
    pool: new Pool({
      host: process.env.SHARD1_HOST || 'localhost',
      port: parseInt(process.env.SHARD1_PORT || '5431', 10),
      user: 'admin',
      password: 'password123',
      database: 'ecommerce_db',
      connectionTimeoutMillis: 2000,
    }),
  },
  {
    name: 'shard2',
    pool: new Pool({
      host: process.env.SHARD2_HOST || 'localhost',
      port: parseInt(process.env.SHARD2_PORT || '5432', 10),
      user: 'admin',
      password: 'password123',
      database: 'ecommerce_db',
      connectionTimeoutMillis: 2000,
    }),
  },
  {
    name: 'shard3',
    pool: new Pool({
      host: process.env.SHARD3_HOST || 'localhost',
      port: parseInt(process.env.SHARD3_PORT || '5433', 10),
      user: 'admin',
      password: 'password123',
      database: 'ecommerce_db',
      connectionTimeoutMillis: 2000,
    }),
  },
];

// Ambil shard yang aktif sesuai SHARD_COUNT
const activeShards = ALL_SHARDS.slice(0, SHARD_COUNT);

// Fungsi Hash/Modulo Sharding Key: customer_id % SHARD_COUNT
function getShardForCustomer(customerId) {
  const index = Math.abs(parseInt(customerId, 10)) % SHARD_COUNT;
  return activeShards[index];
}

// Membersihkan data duplikat awal agar tiap shard hanya menyimpan partisi miliknya
async function initPartitionCleanup() {
  for (let i = 0; i < activeShards.length; i++) {
    try {
      await activeShards[i].pool.query(
        'DELETE FROM customers WHERE MOD(id, $1) != $2',
        [SHARD_COUNT, i]
      );
      await activeShards[i].pool.query(
        'DELETE FROM orders WHERE MOD(customer_id, $1) != $2',
        [SHARD_COUNT, i]
      );
    } catch (err) {
      console.error(`[Init] Menunggu ${activeShards[i].name} siap...`);
    }
  }
}

// ============================================================================
// 1. SINGLE-SHARD QUERY: Mengambil 1 customer berdasarkan ID (misal /customers/7)
// ============================================================================
app.get('/customers/:id', async (req, res) => {
  const customerId = parseInt(req.params.id, 10);
  if (isNaN(customerId)) {
    return res.status(400).json({ error: 'ID customer harus berupa angka' });
  }

  const targetShard = getShardForCustomer(customerId);

  try {
    const custRes = await targetShard.pool.query(
      'SELECT * FROM customers WHERE id = $1',
      [customerId]
    );

    if (custRes.rows.length === 0) {
      return res.status(404).json({
        message: 'Customer tidak ditemukan',
        routed_to: targetShard.name,
      });
    }

    // Co-located query: mengambil orders milik customer dari shard yang sama
    const orderRes = await targetShard.pool.query(
      'SELECT * FROM orders WHERE customer_id = $1',
      [customerId]
    );

    res.json({
      query_type: 'SINGLE_SHARD_LOOKUP',
      active_shards: SHARD_COUNT,
      served_by: targetShard.name,
      customer: custRes.rows[0],
      orders: orderRes.rows,
    });
  } catch (err) {
    // Jika shard tujuan mati (CP behavior untuk data non-replikasi)
    res.status(503).json({
      error: `Node ${targetShard.name} tidak dapat dijangkau (Partition/Node Failure)`,
      cap_note: 'Data customer di-shard tanpa replikasi penuh sehingga partisi ini unavailable.',
      detail: err.message,
    });
  }
});

// ============================================================================
// 2. SCATTER-GATHER QUERY: Mengambil semua customer dari seluruh shard aktif
// ============================================================================
app.get('/customers', async (req, res) => {
  const results = await Promise.allSettled(
    activeShards.map(async (shard) => {
      const result = await shard.pool.query('SELECT * FROM customers ORDER BY id ASC');
      return result.rows.map((row) => ({ ...row, _shard: shard.name }));
    })
  );

  const customers = [];
  const failedShards = [];

  results.forEach((result, idx) => {
    if (result.status === 'fulfilled') {
      customers.push(...result.value);
    } else {
      failedShards.push(activeShards[idx].name);
    }
  });

  customers.sort((a, b) => a.id - b.id);

  res.status(failedShards.length > 0 ? 206 : 200).json({
    query_type: 'SCATTER_GATHER',
    active_shards: SHARD_COUNT,
    total_customers: customers.length,
    failed_shards: failedShards,
    data: customers,
  });
});

// ============================================================================
// 3. REPLICATED READ + FAILOVER: Mengambil katalog produk (AP / PA-EL)
// ============================================================================
let rrIndex = 0;
app.get('/products', async (req, res) => {
  // Round-robin load balancing + automatic failover ke replika yang hidup
  for (let attempt = 0; attempt < activeShards.length; attempt++) {
    const shard = activeShards[(rrIndex + attempt) % activeShards.length];
    try {
      const result = await shard.pool.query('SELECT * FROM products ORDER BY id ASC');
      rrIndex = (rrIndex + 1) % activeShards.length;

      return res.json({
        query_type: 'REPLICATED_READ_WITH_FAILOVER',
        served_by: shard.name,
        total_products: result.rows.length,
        data: result.rows,
      });
    } catch (err) {
      // Lanjut mencoba replika berikutnya jika shard ini mati
      continue;
    }
  }

  res.status(503).json({ error: 'Seluruh replika produk tidak tersedia' });
});

// ============================================================================
// 4. AGREGASI LINTAS SHARD: Menghitung total transaksi & pendapatan global
// ============================================================================
app.get('/analytics/summary', async (req, res) => {
  try {
    const shardStats = await Promise.all(
      activeShards.map(async (shard) => {
        const q = await shard.pool.query(`
          SELECT 
            COUNT(*)::int AS total_orders,
            COALESCE(SUM(total_price), 0)::numeric AS total_revenue,
            COALESCE(AVG(total_price), 0)::numeric AS avg_order_value
          FROM orders
          WHERE status = 'COMPLETED'
        `);
        return {
          shard: shard.name,
          ...q.rows[0],
        };
      })
    );

    const globalTotalOrders = shardStats.reduce((acc, s) => acc + s.total_orders, 0);
    const globalTotalRevenue = shardStats.reduce((acc, s) => acc + parseFloat(s.total_revenue), 0);

    res.json({
      query_type: 'CROSS_SHARD_AGGREGATION',
      active_shards: SHARD_COUNT,
      global_summary: {
        total_orders: globalTotalOrders,
        total_revenue: globalTotalRevenue,
        average_order_value: globalTotalOrders > 0 ? +(globalTotalRevenue / globalTotalOrders).toFixed(2) : 0,
      },
      per_shard_breakdown: shardStats,
    });
  } catch (err) {
    res.status(500).json({
      error: 'Gagal menghitung agregasi lintas shard karena salah satu shard mati',
      detail: err.message,
    });
  }
});

// ============================================================================
// 5. TRANSAKSI LINTAS SHARD (SAGA PATTERN + COMPENSATING ROLLBACK)
//    Membuat order baru: kurangi stok di semua replika + simpan order di shard customer
// ============================================================================
app.post('/orders', async (req, res) => {
  const { customer_id, product_id, quantity, simulate_fail } = req.body;

  if (!customer_id || !product_id || !quantity || quantity <= 0) {
    return res.status(400).json({ error: 'customer_id, product_id, dan quantity (>0) wajib diisi' });
  }

  const customerShard = getShardForCustomer(customer_id);
  const updatedProductShards = [];
  const orderId = `ORD-${Date.now()}-${Math.floor(Math.random() * 1000)}`;

  try {
    // Langkah 1: Validasi keberadaan customer di shard miliknya
    const custCheck = await customerShard.pool.query(
      'SELECT id, name FROM customers WHERE id = $1',
      [customer_id]
    );
    if (custCheck.rows.length === 0) {
      return res.status(404).json({ error: `Customer ID ${customer_id} tidak ditemukan di ${customerShard.name}` });
    }

    // Langkah 2 (Saga Step 1): Kurangi stok produk di SELURUH replika secara konsisten
    let productPrice = 0;
    for (const shard of activeShards) {
      const stockRes = await shard.pool.query(
        `UPDATE products 
         SET stock = stock - $1 
         WHERE id = $2 AND stock >= $1 
         RETURNING price, stock`,
        [quantity, product_id]
      );

      if (stockRes.rows.length === 0) {
        throw new Error(`Stok produk ID ${product_id} tidak mencukupi atau produk tidak ada di ${shard.name}`);
      }

      productPrice = parseFloat(stockRes.rows[0].price);
      updatedProductShards.push(shard);
    }

    // Simulasi kegagalan jaringan/node di tengah transaksi (untuk pengujian soal no. 4)
    if (simulate_fail === true) {
      throw new Error('SIMULATED_NETWORK_FAILURE: Koneksi ke shard order terputus saat commit!');
    }

    // Langkah 3 (Saga Step 2): Simpan transaksi order ke shard milik customer
    const totalPrice = productPrice * quantity;
    const insertOrder = await customerShard.pool.query(
      `INSERT INTO orders (id, customer_id, product_id, quantity, total_price, status)
       VALUES ($1, $2, $3, $4, $5, 'COMPLETED')
       RETURNING *`,
      [orderId, customer_id, product_id, quantity, totalPrice]
    );

    return res.status(201).json({
      transaction_type: 'CROSS_SHARD_SAGA',
      status: 'COMMITTED',
      order_shard: customerShard.name,
      replicated_stock_updated_on: updatedProductShards.map((s) => s.name),
      order: insertOrder.rows[0],
    });
  } catch (err) {
    // COMPENSATING TRANSACTION (ROLLBACK): Kembalikan stok pada shard yang sudah terlanjur dikurangi
    console.error('[SAGA ROLLBACK] Terjadi kegagalan transaksi:', err.message);
    for (const shard of updatedProductShards) {
      try {
        await shard.pool.query(
          'UPDATE products SET stock = stock + $1 WHERE id = $2',
          [quantity, product_id]
        );
      } catch (compErr) {
        console.error(`[CRITICAL] Gagal kompensasi stok di ${shard.name}:`, compErr.message);
      }
    }

    return res.status(409).json({
      transaction_type: 'CROSS_SHARD_SAGA',
      status: 'ROLLED_BACK',
      reason: err.message,
      compensated_shards: updatedProductShards.map((s) => s.name),
    });
  }
});

// Endpoint Health Check
app.get('/health', async (req, res) => {
  const status = await Promise.all(
    activeShards.map(async (shard) => {
      try {
        await shard.pool.query('SELECT 1');
        return { shard: shard.name, status: 'UP' };
      } catch {
        return { shard: shard.name, status: 'DOWN' };
      }
    })
  );
  res.json({ active_shards: SHARD_COUNT, nodes: status });
});

const PORT = 3000;
app.listen(PORT, async () => {
  console.log(`Server E-Commerce Terdistribusi berjalan di http://localhost:${PORT} dengan ${SHARD_COUNT} shard aktif.`);
  setTimeout(initPartitionCleanup, 3000);
});