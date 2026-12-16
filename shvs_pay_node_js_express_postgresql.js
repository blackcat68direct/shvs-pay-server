import express from 'express';
import cors from 'cors';
import pg from 'pg';

const { Pool } = pg;

// =========================================================================
// 1. КОНФИГУРАЦИЯ СЕРВЕРА И ПОДКЛЮЧЕНИЕ К POSTGRESQL
// =========================================================================
const PORT = Number(process.env.PORT) || 3000;
const DATABASE_URL = process.env.DATABASE_URL || '';
const EMPEROR_EMAIL = (process.env.EMPEROR_EMAIL || 'blackcat68.direct@gmail.com').toLowerCase();
const MAX_TRANSFER = Number(process.env.MAX_TRANSFER) || 1_000_000_000;

if (!DATABASE_URL) {
  console.warn('Внимание: переменная окружения DATABASE_URL не задана. Укажите строку подключения PostgreSQL.');
}

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: process.env.PGSSLMODE === 'disable' ? false : { rejectUnauthorized: false }
});

const app = express();
app.use(cors());
app.use(express.json({ limit: '5mb' }));

// =========================================================================
// 2. ИНИЦИАЛИЗАЦИЯ ТАБЛИЦ POSTGRESQL И ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ
// =========================================================================
async function initDatabase() {
  if (!DATABASE_URL) return;
  const client = await pool.connect();
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS shvs_registry (
        id TEXT PRIMARY KEY,
        payload JSONB NOT NULL,
        updated_at TIMESTAMPTZ DEFAULT NOW()
      );
    `);

    await client.query(`
      INSERT INTO shvs_registry (id, payload)
      VALUES ('global_registry', '{"users":[],"transactions":[],"appointments":[]}'::jsonb)
      ON CONFLICT (id) DO NOTHING;
    `);
  } finally {
    client.release();
  }
}

function isEmperorUser(user) {
  return Boolean(user && typeof user.email === 'string' && user.email.toLowerCase() === EMPEROR_EMAIL);
}

function generateAccountNumber(prefix = '40820') {
  let digits = prefix;
  while (digits.length < 20) {
    digits += Math.floor(Math.random() * 10);
  }
  return digits;
}

function generateTxId() {
  return `tx_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 7)}`;
}

async function loadRegistryPayload(client) {
  const res = await client.query(
    'SELECT payload FROM shvs_registry WHERE id = $1 FOR UPDATE',
    ['global_registry']
  );
  const raw = res.rows[0]?.payload || {};
  return {
    updatedAt: Date.now(),
    users: Array.isArray(raw.users) ? raw.users : [],
    transactions: Array.isArray(raw.transactions) ? raw.transactions : [],
    appointments: Array.isArray(raw.appointments) ? raw.appointments : []
  };
}

async function saveRegistryPayload(client, payload) {
  const nextPayload = {
    ...payload,
    updatedAt: Date.now()
  };
  await client.query(
    `INSERT INTO shvs_registry (id, payload, updated_at)
     VALUES ('global_registry', $1::jsonb, NOW())
     ON CONFLICT (id) DO UPDATE
     SET payload = EXCLUDED.payload, updated_at = NOW()`,
    [JSON.stringify(nextPayload)]
  );
  return nextPayload;
}

// =========================================================================
// 3. МАРШРУТЫ ЗДОРОВЬЯ И СИНХРОНИЗАЦИИ РЕЕСТРА
// =========================================================================
app.get('/health', async (req, res) => {
  try {
    if (DATABASE_URL) {
      await pool.query('SELECT 1');
    }
    return res.json({ ok: true, service: 'ShVS.Pay Bank Server', dbConnected: Boolean(DATABASE_URL) });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/registry', async (req, res) => {
  const client = await pool.connect();
  try {
    const payload = await loadRegistryPayload(client);
    await client.query('COMMIT');
    return res.json({ ok: true, registry: payload });
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    return res.status(500).json({ ok: false, error: err.message });
  } finally {
    client.release();
  }
});

app.post('/api/registry/sync', async (req, res) => {
  const incoming = req.body?.registry || req.body || {};
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const current = await loadRegistryPayload(client);

    const userMap = new Map();
    for (const u of current.users) {
      if (u && u.email) userMap.set(String(u.email).toLowerCase(), u);
    }
    if (Array.isArray(incoming.users)) {
      for (const u of incoming.users) {
        if (!u || !u.email) continue;
        const key = String(u.email).toLowerCase();
        if (!userMap.has(key)) {
          userMap.set(key, u);
        } else {
          const prev = userMap.get(key);
          userMap.set(key, {
            ...prev,
            ...u,
            mainBalance: Number.isFinite(Number(u.mainBalance)) ? Number(u.mainBalance) : prev.mainBalance,
            cards: Array.isArray(u.cards) && u.cards.length > 0 ? u.cards : prev.cards,
            jobs: Array.isArray(u.jobs) ? u.jobs : prev.jobs,
            salaryAccounts: u.salaryAccounts && typeof u.salaryAccounts === 'object' ? u.salaryAccounts : prev.salaryAccounts,
            salaryHistory: u.salaryHistory && typeof u.salaryHistory === 'object' ? u.salaryHistory : prev.salaryHistory
          });
        }
      }
    }

    const txIds = new Set(current.transactions.map(t => t.id));
    const transactions = [...current.transactions];
    if (Array.isArray(incoming.transactions)) {
      for (const t of incoming.transactions) {
        if (t && t.id && !txIds.has(t.id)) {
          txIds.add(t.id);
          transactions.push(t);
        }
      }
    }
    transactions.sort((a, b) => new Date(b.date || 0) - new Date(a.date || 0));

    const appIds = new Set(current.appointments.map(a => a.id));
    const appointments = [...current.appointments];
    if (Array.isArray(incoming.appointments)) {
      for (const a of incoming.appointments) {
        if (a && a.id && !appIds.has(a.id)) {
          appIds.add(a.id);
          appointments.push(a);
        }
      }
    }

    const saved = await saveRegistryPayload(client, {
      users: Array.from(userMap.values()),
      transactions: transactions.slice(0, 200),
      appointments: appointments.slice(0, 200)
    });

    await client.query('COMMIT');
    return res.json({ ok: true, registry: saved });
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    return res.status(500).json({ ok: false, error: err.message });
  } finally {
    client.release();
  }
});

// =========================================================================
// 4. АТОМАРНЫЙ ПЕРЕВОД МЕЖДУ ГРАЖДАНАМИ (/api/transfers)
// =========================================================================
app.post('/api/transfers', async (req, res) => {
  const { senderId, recipientId, amount, comment = '' } = req.body || {};
  const numericAmount = Math.floor(Number(amount) || 0);

  if (!senderId || !recipientId) {
    return res.status(400).json({ ok: false, error: 'Не указан отправитель или получатель.' });
  }
  if (senderId === recipientId) {
    return res.status(400).json({ ok: false, error: 'Нельзя перевести средства самому себе.' });
  }
  if (numericAmount <= 0 || numericAmount > MAX_TRANSFER) {
    return res.status(400).json({ ok: false, error: 'Некорректная сумма или превышен лимит перевода.' });
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const payload = await loadRegistryPayload(client);
    const users = payload.users;

    const sender = users.find(u => u.id === senderId);
    const recipient = users.find(u => u.id === recipientId);

    if (!sender || !recipient) {
      await client.query('ROLLBACK');
      return res.status(404).json({ ok: false, error: 'Отправитель или получатель не найден в реестре.' });
    }

    const recipientHasCard = Array.isArray(recipient.cards) && recipient.cards.length > 0;
    if (!recipientHasCard) {
      await client.query('ROLLBACK');
      return res.status(400).json({ ok: false, error: 'У получателя должна быть оформлена карта ShVS Bank.' });
    }

    const currentSenderBalance = Number(sender.mainBalance) || 0;
    if (currentSenderBalance < numericAmount) {
      await client.query('ROLLBACK');
      return res.status(400).json({ ok: false, error: 'Недостаточно средств на основном счёте.' });
    }

    sender.mainBalance = currentSenderBalance - numericAmount;
    recipient.mainBalance = (Number(recipient.mainBalance) || 0) + numericAmount;

    const cleanComment = String(comment || '').trim();
    const tx = {
      id: generateTxId(),
      type: 'transfer',
      fromUserId: sender.id,
      toUserId: recipient.id,
      amount: numericAmount,
      title: cleanComment
        ? `Перевод: ${sender.fullName} → ${recipient.fullName} («${cleanComment}»)`
        : `Перевод: ${sender.fullName} → ${recipient.fullName}`,
      status: 'Выполнено',
      date: new Date().toISOString()
    };

    payload.transactions.unshift(tx);
    await saveRegistryPayload(client, payload);
    await client.query('COMMIT');

    return res.json({
      ok: true,
      transaction: tx,
      senderBalance: sender.mainBalance,
      recipientBalance: recipient.mainBalance
    });
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    return res.status(500).json({ ok: false, error: err.message });
  } finally {
    client.release();
  }
});

// =========================================================================
// 5. МАССОВАЯ ВЫПЛАТА ЗАРПЛАТЫ ИМПЕРАТОРОМ (/api/admin/salaries/pay)
// =========================================================================
app.post('/api/admin/salaries/pay', async (req, res) => {
  const { actorId, jobs = [], dateKey } = req.body || {};

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const payload = await loadRegistryPayload(client);
    const users = payload.users;

    const actor = users.find(u => u.id === actorId);
    if (!isEmperorUser(actor)) {
      await client.query('ROLLBACK');
      return res.status(403).json({ ok: false, error: 'Доступ запрещён: требуется статус Императора.' });
    }

    const jobMap = new Map();
    if (Array.isArray(jobs)) {
      for (const j of jobs) {
        if (j && j.id) jobMap.set(j.id, j);
      }
    }

    let totalPaid = 0;
    let paidCitizens = 0;

    for (const user of users) {
      if (!Array.isArray(user.jobs) || user.jobs.length === 0) continue;
      const hours = dateKey && user.lastCheckInDate === dateKey ? 10 : 8;
      let userGotPaid = false;

      user.salaryAccounts = user.salaryAccounts && typeof user.salaryAccounts === 'object' ? user.salaryAccounts : {};
      user.salaryHistory = user.salaryHistory && typeof user.salaryHistory === 'object' ? user.salaryHistory : {};

      for (const jobId of user.jobs) {
        const job = jobMap.get(jobId);
        if (!job) continue;
        const rate = Math.max(0, Number(job.rate) || 0);
        const payout = rate * hours;

        if (!user.salaryAccounts[jobId]) {
          user.salaryAccounts[jobId] = {
            accountNumber: generateAccountNumber('40820'),
            balance: 0
          };
        }
        user.salaryAccounts[jobId].balance = (Number(user.salaryAccounts[jobId].balance) || 0) + payout;

        if (!Array.isArray(user.salaryHistory[jobId])) {
          user.salaryHistory[jobId] = [];
        }
        user.salaryHistory[jobId].unshift({
          date: new Date().toISOString(),
          hoursPaid: hours,
          amount: payout
        });

        totalPaid += payout;
        userGotPaid = true;

        payload.transactions.unshift({
          id: generateTxId(),
          type: 'salary',
          fromUserId: null,
          toUserId: user.id,
          amount: payout,
          title: `Зарплата (${job.title}, ${hours} ч.) → ${user.fullName}`,
          status: 'Выполнено',
          date: new Date().toISOString()
        });
      }

      if (userGotPaid) paidCitizens += 1;
    }

    await saveRegistryPayload(client, payload);
    await client.query('COMMIT');

    return res.json({
      ok: true,
      paidCitizens,
      totalPaid
    });
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    return res.status(500).json({ ok: false, error: err.message });
  } finally {
    client.release();
  }
});

// =========================================================================
// 6. ЗАПУСК СЕРВЕРА
// =========================================================================
initDatabase()
  .then(() => {
    app.listen(PORT, () => {
      console.log(`ShVS.Pay Bank Server запущен на порту ${PORT}`);
    });
  })
  .catch((err) => {
    console.error('Ошибка инициализации базы данных PostgreSQL:', err);
    app.listen(PORT, () => {
      console.log(`ShVS.Pay Bank Server запущен на порту ${PORT} (без инициализации БД)`);
    });
  });