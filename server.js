import express from 'express';
import { fileURLToPath } from 'url';
import path from 'path';
import fs from 'fs';
import { TOOLS, CONFIRM_TOOLS, DANGER_TOOLS, TOOL_SCHEMA } from './tools.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();

// ─── Data Directory ──────────────────────────────────────
const DATA_DIR = path.join(__dirname, 'data');
const CONVERSATIONS_FILE = path.join(DATA_DIR, 'conversations.json');
const CONFIG_FILE = path.join(DATA_DIR, 'config.json');

// Ensure data directory exists
if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

// ─── Config ──────────────────────────────────────────────
let serverConfig = {
    port: 3000,
    defaultModel: 'qwen3.5-0.8b',
    systemPromptExtra: '',
    backendPrimary: 'http://127.0.0.1:1234',
    backendFallback: 'http://127.0.0.1:11434',
};

if (fs.existsSync(CONFIG_FILE)) {
    try {
        Object.assign(serverConfig, JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8')));
    } catch { /* keep defaults */ }
}

const PORT = process.env.PORT || serverConfig.port || 3000;

function saveConfig() {
    fs.writeFileSync(CONFIG_FILE, JSON.stringify(serverConfig, null, 2));
}

// ─── Backend Auto-Detection ──────────────────────────────
// LM Studio (OpenAI-compatible API on port 1234) — PRIMARY
// Ollama (port 11434) — FALLBACK
const BACKENDS = [
    { name: 'LM Studio', base: serverConfig.backendPrimary, type: 'openai' },
    { name: 'LM Studio', base: 'http://localhost:1234', type: 'openai' },
    { name: 'Ollama', base: serverConfig.backendFallback, type: 'ollama' },
    { name: 'Ollama', base: 'http://localhost:11434', type: 'ollama' },
];

let activeBackend = null;
let lastBackendCheck = 0;
const BACKEND_CACHE_TTL = 30000; // 30 seconds

async function detectBackend(force = false) {
    const now = Date.now();
    // Return cached result if still valid
    if (!force && activeBackend && (now - lastBackendCheck) < BACKEND_CACHE_TTL) {
        return activeBackend;
    }

    for (const backend of BACKENDS) {
        try {
            const url = backend.type === 'openai'
                ? `${backend.base}/v1/models`
                : `${backend.base}/api/tags`;
            const res = await fetch(url, { signal: AbortSignal.timeout(3000) });
            if (res.ok) {
                activeBackend = backend;
                lastBackendCheck = now;
                return backend;
            }
        } catch { /* try next */ }
    }
    activeBackend = null;
    lastBackendCheck = now;
    return null;
}

// Middleware
app.use(express.json({ limit: '10mb' }));
app.use(express.static(path.join(__dirname, 'public')));

// ─── Live Web Proxy Endpoint (Permits in-app viewing without X-Frame-Options blocking) ────
app.get('/api/browse', async (req, res) => {
    let targetUrl = req.query.url;
    if (!targetUrl) return res.status(400).send('url parameter is required');
    if (!targetUrl.match(/^https?:\/\//i)) {
        targetUrl = 'https://' + targetUrl;
    }

    try {
        const parsedTarget = new URL(targetUrl);
        const fetchRes = await fetch(targetUrl, {
            headers: {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                'Accept-Language': 'en-US,en;q=0.9'
            },
            signal: AbortSignal.timeout(12000),
            redirect: 'follow'
        });

        const contentType = fetchRes.headers.get('content-type') || '';
        if (!contentType.includes('text/html')) {
            return res.redirect(targetUrl);
        }

        let html = await fetchRes.text();

        // Inject <base href="..."> so relative paths (CSS, images, links) work seamlessly
        const baseHref = `${parsedTarget.origin}${parsedTarget.pathname.substring(0, parsedTarget.pathname.lastIndexOf('/') + 1)}`;
        const baseTag = `<base href="${baseHref}">`;

        if (/<head>/i.test(html)) {
            html = html.replace(/<head>/i, `<head>${baseTag}`);
        } else {
            html = baseTag + html;
        }

        // Neutralize frame-busting scripts
        html = html.replace(/if\s*\(\s*(?:window\.)?top\s*!==\s*(?:window\.)?self\s*\)/gi, 'if (false)');
        html = html.replace(/(?:window\.)?top\.location\s*=\s*(?:window\.)?self\.location/gi, 'console.log');

        res.setHeader('Content-Type', 'text/html; charset=utf-8');
        res.removeHeader('X-Frame-Options');
        res.removeHeader('Content-Security-Policy');
        res.send(html);
    } catch (err) {
        res.status(500).send(`
            <!DOCTYPE html>
            <html>
            <head>
                <meta charset="utf-8">
                <style>
                    body { margin: 0; font-family: system-ui, -apple-system, sans-serif; background: #0f172a; color: #f8fafc; display: flex; align-items: center; justify-content: center; height: 100vh; flex-direction: column; text-align: center; padding: 20px; box-sizing: border-box; }
                    h2 { margin: 0 0 10px; font-size: 20px; color: #e2e8f0; }
                    p { color: #94a3b8; font-size: 14px; max-width: 480px; line-height: 1.6; margin: 0 0 20px; }
                    a { display: inline-flex; align-items: center; gap: 8px; background: #6366f1; color: #fff; text-decoration: none; padding: 12px 24px; border-radius: 8px; font-weight: 600; font-size: 14px; transition: transform 0.2s, background 0.2s; }
                    a:hover { background: #4f46e5; transform: scale(1.02); }
                </style>
            </head>
            <body>
                <h2>Direct Desktop Window Active</h2>
                <p>This website requires opening directly in your desktop browser. We have also opened it in your desktop browser.</p>
                <a href="${targetUrl}" target="_blank">Open Full Webpage ↗</a>
            </body>
            </html>
        `);
    }
});

// ─── Health Check ────────────────────────────────────────
app.get('/api/health', async (req, res) => {
    const backend = await detectBackend(true); // Always re-check on health
    if (backend) {
        try {
            let modelCount = 0;
            if (backend.type === 'openai') {
                const r = await fetch(`${backend.base}/v1/models`);
                const data = await r.json();
                modelCount = data.data?.length || 0;
            } else {
                const r = await fetch(`${backend.base}/api/tags`);
                const data = await r.json();
                modelCount = data.models?.length || 0;
            }
            res.json({ status: 'ok', backend: backend.name, models: modelCount });
        } catch {
            res.status(503).json({ status: 'error', message: `${backend.name} not responding` });
        }
    } else {
        res.status(503).json({ status: 'error', message: 'No AI backend running. Start LM Studio or Ollama.' });
    }
});

// ─── List Models ─────────────────────────────────────────
app.get('/api/models', async (req, res) => {
    const backend = await detectBackend();
    if (!backend) {
        return res.status(503).json({ error: 'No AI backend running' });
    }

    try {
        let models = [];
        if (backend.type === 'openai') {
            const r = await fetch(`${backend.base}/v1/models`);
            const data = await r.json();
            models = (data.data || []).map(m => ({
                name: m.id,
                size: null,
                modified: null,
                family: m.owned_by || 'local'
            }));
        } else {
            const r = await fetch(`${backend.base}/api/tags`);
            const data = await r.json();
            models = (data.models || []).map(m => ({
                name: m.name,
                size: m.size,
                modified: m.modified_at,
                family: m.details?.family || 'unknown'
            }));
        }
        res.json({ models, default: serverConfig.defaultModel });
    } catch (err) {
        res.status(503).json({ error: `Cannot connect to ${backend.name}` });
    }
});

// ─── Chat (Streaming via SSE) ────────────────────────────
app.post('/api/chat', async (req, res) => {
    const { messages, model } = req.body;
    const selectedModel = model || serverConfig.defaultModel;

    if (!messages || !Array.isArray(messages)) {
        return res.status(400).json({ error: 'messages array is required' });
    }

    const backend = await detectBackend();
    if (!backend) {
        res.setHeader('Content-Type', 'text/event-stream');
        res.write(`data: ${JSON.stringify({ error: 'No AI backend running. Start LM Studio or Ollama.' })}\n\n`);
        res.write('data: [DONE]\n\n');
        return res.end();
    }

    // System prompt
    const extraPrompt = serverConfig.systemPromptExtra ? `\n\n${serverConfig.systemPromptExtra}` : '';
    const systemPrompt = {
        role: 'system',
        content: `You are HARI, a brilliant and friendly personal assistant running 100% offline on the user's local machine. You are powered by ${selectedModel} via ${backend.name}.

Your personality:
- Warm, helpful, and conversational — like a knowledgeable friend
- Concise but thorough — don't ramble, but give complete answers
- Use markdown formatting: **bold**, *italic*, \`code\`, lists, and code blocks when helpful
- If you don't know something, say so honestly
- You can help with: coding, writing, brainstorming, math, explanations, analysis, planning, and general knowledge
- Current date/time context: ${new Date().toLocaleString('en-IN', { weekday: 'long', year: 'numeric', month: 'long', day: 'numeric', hour: '2-digit', minute: '2-digit' })}

Remember: You are fully offline and private. The user's data never leaves their machine.
${extraPrompt}
${TOOL_SCHEMA}`
    };

    const fullMessages = messages[0]?.role === 'system' ? messages : [systemPrompt, ...messages];

    // Set SSE headers
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('X-Accel-Buffering', 'no');

    try {
        if (backend.type === 'openai') {
            await streamOpenAI(backend, selectedModel, fullMessages, res);
        } else {
            await streamOllama(backend, selectedModel, fullMessages, res);
        }
    } catch (err) {
        res.write(`data: ${JSON.stringify({ error: `Server error: ${err.message}` })}\n\n`);
        res.write('data: [DONE]\n\n');
        res.end();
    }
});

// ─── OpenAI-Compatible Streaming (LM Studio) ────────────
async function streamOpenAI(backend, model, messages, res) {
    const apiRes = await fetch(`${backend.base}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            model,
            messages,
            stream: true,
            temperature: 0.7,
            top_p: 0.9,
            max_tokens: 2048
        })
    });

    if (!apiRes.ok) {
        const errText = await apiRes.text();
        res.write(`data: ${JSON.stringify({ error: `${backend.name} error: ${errText}` })}\n\n`);
        res.write('data: [DONE]\n\n');
        return res.end();
    }

    const reader = apiRes.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';

    while (true) {
        const { done, value } = await reader.read();
        if (done) break;

        buffer += decoder.decode(value, { stream: true });
        const lines = buffer.split('\n');
        buffer = lines.pop() || '';

        for (const line of lines) {
            if (!line.startsWith('data: ')) continue;
            const payload = line.slice(6).trim();
            if (payload === '[DONE]') continue;
            if (!payload) continue;

            try {
                const parsed = JSON.parse(payload);
                const delta = parsed.choices?.[0]?.delta;
                if (delta?.content) {
                    res.write(`data: ${JSON.stringify({ content: delta.content })}\n\n`);
                }
                if (parsed.choices?.[0]?.finish_reason === 'stop') {
                    res.write(`data: ${JSON.stringify({ done: true })}\n\n`);
                }
            } catch { /* skip malformed */ }
        }
    }

    // Process remaining buffer
    if (buffer.trim() && buffer.startsWith('data: ')) {
        const payload = buffer.slice(6).trim();
        if (payload && payload !== '[DONE]') {
            try {
                const parsed = JSON.parse(payload);
                const delta = parsed.choices?.[0]?.delta;
                if (delta?.content) {
                    res.write(`data: ${JSON.stringify({ content: delta.content })}\n\n`);
                }
            } catch { /* skip */ }
        }
    }

    res.write('data: [DONE]\n\n');
    res.end();
}

// ─── Ollama Streaming ────────────────────────────────────
async function streamOllama(backend, model, messages, res) {
    const apiRes = await fetch(`${backend.base}/api/chat`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            model,
            messages,
            stream: true,
            options: { temperature: 0.7, top_p: 0.9, num_predict: 2048 }
        })
    });

    if (!apiRes.ok) {
        const errText = await apiRes.text();
        res.write(`data: ${JSON.stringify({ error: `Ollama error: ${errText}` })}\n\n`);
        res.write('data: [DONE]\n\n');
        return res.end();
    }

    const reader = apiRes.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';

    while (true) {
        const { done, value } = await reader.read();
        if (done) break;

        buffer += decoder.decode(value, { stream: true });
        const lines = buffer.split('\n');
        buffer = lines.pop() || '';

        for (const line of lines) {
            if (!line.trim()) continue;
            try {
                const parsed = JSON.parse(line);
                if (parsed.message?.content) {
                    res.write(`data: ${JSON.stringify({ content: parsed.message.content })}\n\n`);
                }
                if (parsed.done) {
                    res.write(`data: ${JSON.stringify({ done: true, total_duration: parsed.total_duration, eval_count: parsed.eval_count })}\n\n`);
                }
            } catch { /* skip */ }
        }
    }

    if (buffer.trim()) {
        try {
            const parsed = JSON.parse(buffer);
            if (parsed.message?.content) {
                res.write(`data: ${JSON.stringify({ content: parsed.message.content })}\n\n`);
            }
            if (parsed.done) {
                res.write(`data: ${JSON.stringify({ done: true })}\n\n`);
            }
        } catch { /* skip */ }
    }

    res.write('data: [DONE]\n\n');
    res.end();
}

// ─── Generate Title for Conversation ─────────────────────
app.post('/api/title', async (req, res) => {
    const { message } = req.body;
    const backend = await detectBackend();
    if (!backend) return res.json({ title: 'New Chat' });

    try {
        const titleMessages = [
            { role: 'system', content: 'Generate a very short title (3-5 words max) for a conversation that starts with the following message. Reply with ONLY the title, no quotes, no punctuation at the end.' },
            { role: 'user', content: message }
        ];

        if (backend.type === 'openai') {
            const r = await fetch(`${backend.base}/v1/chat/completions`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    model: serverConfig.defaultModel,
                    messages: titleMessages,
                    stream: false,
                    temperature: 0.3,
                    max_tokens: 20
                })
            });
            const data = await r.json();
            res.json({ title: data.choices?.[0]?.message?.content?.trim() || 'New Chat' });
        } else {
            const r = await fetch(`${backend.base}/api/chat`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    model: serverConfig.defaultModel,
                    messages: titleMessages,
                    stream: false,
                    options: { temperature: 0.3, num_predict: 20 }
                })
            });
            const data = await r.json();
            res.json({ title: data.message?.content?.trim() || 'New Chat' });
        }
    } catch {
        res.json({ title: 'New Chat' });
    }
});

// ─── List Available Tools ────────────────────────────────
app.get('/api/tools/list', (req, res) => {
    const tools = Object.keys(TOOLS).map(name => ({
        name,
        confirm: CONFIRM_TOOLS.has(name),
        danger: DANGER_TOOLS.has(name)
    }));
    res.json({ tools });
});

// ─── Execute a Tool ──────────────────────────────────────
app.post('/api/tools/execute', async (req, res) => {
    const { tool, args } = req.body;

    if (!tool || !TOOLS[tool]) {
        return res.status(400).json({ success: false, output: '', error: `Unknown tool: ${tool}` });
    }

    try {
        const result = await TOOLS[tool](args || {});
        res.json(result);
    } catch (err) {
        res.status(500).json({ success: false, output: '', error: err.message });
    }
});

// ─── Conversations (Server-side Persistence) ────────────
function loadConversations() {
    if (!fs.existsSync(CONVERSATIONS_FILE)) return [];
    try {
        return JSON.parse(fs.readFileSync(CONVERSATIONS_FILE, 'utf8'));
    } catch { return []; }
}

function saveConversations(conversations) {
    fs.writeFileSync(CONVERSATIONS_FILE, JSON.stringify(conversations, null, 2));
}

// GET all conversations
app.get('/api/conversations', (req, res) => {
    const conversations = loadConversations();
    res.json({ conversations });
});

// POST save all conversations (bulk sync from client)
app.post('/api/conversations', (req, res) => {
    const { conversations } = req.body;
    if (!Array.isArray(conversations)) {
        return res.status(400).json({ error: 'conversations array required' });
    }
    saveConversations(conversations);
    res.json({ success: true });
});

// DELETE a single conversation
app.delete('/api/conversations/:id', (req, res) => {
    let conversations = loadConversations();
    conversations = conversations.filter(c => c.id !== req.params.id);
    saveConversations(conversations);
    res.json({ success: true });
});

// ─── Config Endpoints ─────────────────────────────────────
app.get('/api/config', (req, res) => {
    res.json(serverConfig);
});

app.post('/api/config', (req, res) => {
    const allowed = ['port', 'defaultModel', 'systemPromptExtra', 'backendPrimary', 'backendFallback'];
    for (const key of allowed) {
        if (key in req.body) serverConfig[key] = req.body[key];
    }
    // Update backend list
    BACKENDS[0].base = serverConfig.backendPrimary;
    BACKENDS[1].base = serverConfig.backendFallback;
    // Reset cache
    activeBackend = null;
    lastBackendCheck = 0;
    saveConfig();
    res.json({ success: true, config: serverConfig });
});

// ─── Fallback to index.html ─────────────────────────────
app.get('*', (req, res) => {
    res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// ─── Start Server ────────────────────────────────────────
const HOST = process.env.HOST || '0.0.0.0';
const server = app.listen(PORT, HOST, async () => {
    console.log(`\n  ╔══════════════════════════════════════════╗`);
    console.log(`  ║   🤖 HARI — Personal Assistant            ║`);
    console.log(`  ║   🌐 http://localhost:${PORT}                ║`);
    console.log(`  ║   🌐 http://127.0.0.1:${PORT}                ║`);
    console.log(`  ║   🧠 Model: ${serverConfig.defaultModel.padEnd(27)}║`);
    console.log(`  ║   🔒 100% Offline & Private               ║`);
    console.log(`  ╚══════════════════════════════════════════╝\n`);
    const backend = await detectBackend(true);
    if (backend) {
        console.log(`  ✅ Connected to ${backend.name} at ${backend.base}`);
    } else {
        console.log('  ⚠️  No AI backend detected. Start LM Studio or Ollama.');
    }
});

// ─── Graceful Shutdown ───────────────────────────────────
function gracefulShutdown(signal) {
    console.log(`\n  🛑 Received ${signal}. Shutting down gracefully...`);
    server.close(() => {
        console.log('  ✅ Server closed. Goodbye!\n');
        process.exit(0);
    });
    // Force close after 5 seconds
    setTimeout(() => process.exit(1), 5000);
}

process.on('SIGINT', () => gracefulShutdown('SIGINT'));
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
