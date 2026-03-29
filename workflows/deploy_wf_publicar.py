#!/usr/bin/env python3
"""Deploy the JurisArgentina publication workflow to n8n."""

import json
import requests
import urllib3
urllib3.disable_warnings()

N8N_URL = "https://n8n.abogadoenquilmes.com"
N8N_KEY = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiI1ZjZmOTcwMC0zZDM3LTQxNWYtODYzYy03NzA0YmE4NmMxMzEiLCJpc3MiOiJuOG4iLCJhdWQiOiJwdWJsaWMtYXBpIiwianRpIjoiY2Y0NjJlODEtZTViYS00NTA4LWJiNzktZGU3YWY5OWU1YzljIiwiaWF0IjoxNzczMDIzNjE1fQ.2XUOKjFr9fNJUGb_G8Zn9DrS-s-58f0SpEqfcv0O8mk"
HEADERS = {"X-N8N-API-KEY": N8N_KEY, "Content-Type": "application/json"}

workflow = {
    "name": "JurisArgentina - Publicar Fallo del Dia",
    "nodes": [
        {
            "parameters": {
                "rule": {"interval": [{"field": "hours", "hoursInterval": 8}]}
            },
            "name": "Cada 8 horas",
            "type": "n8n-nodes-base.scheduleTrigger",
            "typeVersion": 1.2,
            "position": [220, 300]
        },
        {
            "parameters": {
                "method": "GET",
                "url": "https://n8n.abogadoenquilmes.com/webhook/juris-state-get",
                "options": {"timeout": 10000}
            },
            "name": "Leer Estado",
            "type": "n8n-nodes-base.httpRequest",
            "typeVersion": 4.2,
            "position": [440, 300],
            "onError": "continueRegularOutput"
        },
        {
            "parameters": {
                "jsCode": "const state = $input.first().json || {};\nconst lastId = state.lastPublishedId || 0;\nreturn [{ json: { lastId } }];"
            },
            "name": "Preparar",
            "type": "n8n-nodes-base.code",
            "typeVersion": 2,
            "position": [660, 300]
        },
        {
            "parameters": {
                "operation": "executeQuery",
                "query": "SELECT id, fuente, tribunal, jurisdiccion, materia, fecha, caratula, LEFT(sumario,2500) as sumario, LEFT(texto_completo,3000) as texto_completo, voces, magistrados, url_original FROM fallos WHERE id > {{ $json.lastId }} AND sumario IS NOT NULL AND LENGTH(sumario) > 200 AND fecha >= '2020-01-01' ORDER BY fecha DESC, id DESC LIMIT 5",
                "options": {}
            },
            "name": "Query DB",
            "type": "n8n-nodes-base.postgres",
            "typeVersion": 2.5,
            "position": [880, 300]
        },
        {
            "parameters": {
                "jsCode": "const fallos = $input.all();\nif (!fallos || fallos.length === 0) return [];\nconst f = fallos[0].json;\nreturn [{ json: { id: f.id, fuente: f.fuente||'', tribunal: f.tribunal||'Tribunal', jurisdiccion: f.jurisdiccion||'', materia: f.materia||'Derecho', fecha: f.fecha||'', caratula: f.caratula||'', sumario: f.sumario||'', texto_completo: f.texto_completo||'', voces: Array.isArray(f.voces)?f.voces.join(', '):(f.voces||''), magistrados: f.magistrados||'', url_original: f.url_original||'' } }];"
            },
            "name": "Seleccionar Fallo",
            "type": "n8n-nodes-base.code",
            "typeVersion": 2,
            "position": [1100, 300]
        },
        {
            "parameters": {
                "promptType": "define",
                "text": "Sos un abogado argentino experto. Analiza este fallo y genera contenido.\n\nFALLO:\n- Tribunal: {{ $json.tribunal }}\n- Fecha: {{ $json.fecha }}\n- Caratula: {{ $json.caratula }}\n- Materia: {{ $json.materia }}\n- Voces: {{ $json.voces }}\n- Sumario: {{ $json.sumario }}\n\nGenera JSON puro (sin markdown):\n{\"titulo\":\"Max 80 chars\",\"instagram_caption\":\"Max 1800 chars. Educativo, claro. Terminar con Fuente: JurisArgentina - abogadoenquilmes.com y 5 hashtags\",\"linkedin_post\":\"Max 1200 chars. Profesional, sin emojis excesivos. Cerrar con Fuente: JurisArgentina | abogadoenquilmes.com\",\"blog_titulo\":\"SEO friendly max 100 chars\",\"blog_html\":\"600-900 palabras HTML. h2, p, blockquote, strong.\",\"whatsapp_resumen\":\"Max 500 chars. Punto clave del fallo.\",\"imagen_prompt\":\"English. Professional legal illustration, corporate blue, minimalist. 80 words max.\"}",
                "options": {"maxTokens": 4096, "temperature": 0.6}
            },
            "name": "Analizar con Groq",
            "type": "@n8n/n8n-nodes-langchain.chainLlm",
            "typeVersion": 1.2,
            "position": [1320, 300]
        },
        {
            "parameters": {
                "model": "llama-3.3-70b-versatile",
                "options": {}
            },
            "name": "Groq LLM",
            "type": "@n8n/n8n-nodes-langchain.lmChatGroq",
            "typeVersion": 1,
            "position": [1320, 500],
            "credentials": {
                "groqApi": {"id": "m5jPVIXob43KSvlJ", "name": "Groq API"}
            }
        },
        {
            "parameters": {
                "jsCode": "const raw = $input.first().json.text || $input.first().json.response || '';\nlet c;\ntry { c = JSON.parse(raw); } catch(e) {\n  const m = raw.match(/\\{[\\s\\S]*\\}/);\n  if (m) c = JSON.parse(m[0]); else throw new Error('Parse fail');\n}\nconst f = $('Seleccionar Fallo').first().json;\nreturn [{ json: { ...c, fallo_id: f.id, fallo_tribunal: f.tribunal, fallo_fecha: f.fecha, fallo_caratula: f.caratula, fallo_url: f.url_original } }];"
            },
            "name": "Parsear",
            "type": "n8n-nodes-base.code",
            "typeVersion": 2,
            "position": [1540, 300]
        },
        {
            "parameters": {
                "jsCode": "// Delay aleatorio 15-90 seg para parecer humano\nconst delay = Math.floor(Math.random() * 75000) + 15000;\nawait new Promise(r => setTimeout(r, delay));\nreturn $input.all();"
            },
            "name": "Delay Humano",
            "type": "n8n-nodes-base.code",
            "typeVersion": 2,
            "position": [1760, 300]
        },
        {
            "parameters": {
                "url": "=https://ig-api.abogadoenquilmes.com/photo/upload/by_url",
                "method": "POST",
                "sendBody": True,
                "specifyBody": "json",
                "jsonBody": "={{ JSON.stringify({ path: 'https://image.pollinations.ai/prompt/' + encodeURIComponent($('Parsear').first().json.imagen_prompt || 'professional legal justice scales blue') + '?width=1080&height=1080&nologo=true', caption: $('Parsear').first().json.instagram_caption || 'JurisArgentina' }) }}",
                "options": {"timeout": 60000}
            },
            "name": "Instagram",
            "type": "n8n-nodes-base.httpRequest",
            "typeVersion": 4.2,
            "position": [1980, 200],
            "onError": "continueRegularOutput",
            "retryOnFail": True,
            "maxTries": 2,
            "waitBetweenTries": 30000
        },
        {
            "parameters": {
                "url": "https://evo.abogadoenquilmes.com/message/sendText/jusdipietro",
                "method": "POST",
                "sendBody": True,
                "specifyBody": "json",
                "jsonBody": "={{ JSON.stringify({ number: '5491158760432', text: '\\ud83d\\udcda *FALLO DEL DIA - JurisArgentina*\\n\\n' + ($('Parsear').first().json.titulo || 'Nuevo fallo') + '\\n\\n' + ($('Parsear').first().json.whatsapp_resumen || '') + '\\n\\n---\\n\\n\\ud83d\\udd35 *LinkedIn (copiar):*\\n' + ($('Parsear').first().json.linkedin_post || '') + '\\n\\n---\\n\\n\\ud83d\\udcdd *Blog titulo:* ' + ($('Parsear').first().json.blog_titulo || '') }) }}",
                "options": {"timeout": 15000}
            },
            "name": "WhatsApp",
            "type": "n8n-nodes-base.httpRequest",
            "typeVersion": 4.2,
            "position": [1980, 400],
            "onError": "continueRegularOutput"
        },
        {
            "parameters": {
                "method": "POST",
                "url": "https://n8n.abogadoenquilmes.com/webhook/juris-state-set",
                "sendBody": True,
                "specifyBody": "json",
                "jsonBody": "={{ JSON.stringify({ lastPublishedId: $('Seleccionar Fallo').first().json.id }) }}",
                "options": {}
            },
            "name": "Guardar Estado",
            "type": "n8n-nodes-base.httpRequest",
            "typeVersion": 4.2,
            "position": [2200, 300]
        },
        {
            "parameters": {"httpMethod": "GET", "path": "juris-state-get", "responseMode": "responseNode", "options": {}},
            "name": "WH Get",
            "type": "n8n-nodes-base.webhook",
            "typeVersion": 2,
            "position": [220, 600]
        },
        {
            "parameters": {"jsCode": "const s=$getWorkflowStaticData('global');return[{json:{lastPublishedId:s.lastPublishedId||0}}];"},
            "name": "Read",
            "type": "n8n-nodes-base.code",
            "typeVersion": 2,
            "position": [440, 600]
        },
        {
            "parameters": {"respondWith": "json", "responseBody": "={{ JSON.stringify($json) }}"},
            "name": "Resp Get",
            "type": "n8n-nodes-base.respondToWebhook",
            "typeVersion": 1.1,
            "position": [660, 600]
        },
        {
            "parameters": {"httpMethod": "POST", "path": "juris-state-set", "responseMode": "responseNode", "options": {}},
            "name": "WH Set",
            "type": "n8n-nodes-base.webhook",
            "typeVersion": 2,
            "position": [220, 800]
        },
        {
            "parameters": {"jsCode": "const s=$getWorkflowStaticData('global');const b=$input.first().json.body||$input.first().json;s.lastPublishedId=b.lastPublishedId;return[{json:{ok:true,id:s.lastPublishedId}}];"},
            "name": "Write",
            "type": "n8n-nodes-base.code",
            "typeVersion": 2,
            "position": [440, 800]
        },
        {
            "parameters": {"respondWith": "json", "responseBody": "={{ JSON.stringify($json) }}"},
            "name": "Resp Set",
            "type": "n8n-nodes-base.respondToWebhook",
            "typeVersion": 1.1,
            "position": [660, 800]
        }
    ],
    "connections": {
        "Cada 8 horas": {"main": [[{"node": "Leer Estado", "type": "main", "index": 0}]]},
        "Leer Estado": {"main": [[{"node": "Preparar", "type": "main", "index": 0}]]},
        "Preparar": {"main": [[{"node": "Query DB", "type": "main", "index": 0}]]},
        "Query DB": {"main": [[{"node": "Seleccionar Fallo", "type": "main", "index": 0}]]},
        "Seleccionar Fallo": {"main": [[{"node": "Analizar con Groq", "type": "main", "index": 0}]]},
        "Groq LLM": {"ai_languageModel": [[{"node": "Analizar con Groq", "type": "ai_languageModel", "index": 0}]]},
        "Analizar con Groq": {"main": [[{"node": "Parsear", "type": "main", "index": 0}]]},
        "Parsear": {"main": [[{"node": "Delay Humano", "type": "main", "index": 0}]]},
        "Delay Humano": {"main": [[{"node": "Instagram", "type": "main", "index": 0}, {"node": "WhatsApp", "type": "main", "index": 0}]]},
        "Instagram": {"main": [[{"node": "Guardar Estado", "type": "main", "index": 0}]]},
        "WH Get": {"main": [[{"node": "Read", "type": "main", "index": 0}]]},
        "Read": {"main": [[{"node": "Resp Get", "type": "main", "index": 0}]]},
        "WH Set": {"main": [[{"node": "Write", "type": "main", "index": 0}]]},
        "Write": {"main": [[{"node": "Resp Set", "type": "main", "index": 0}]]}
    },
    "settings": {"executionOrder": "v1", "timezone": "America/Argentina/Buenos_Aires"}
}

print("Deploying workflow to n8n...")
r = requests.post(
    f"{N8N_URL}/api/v1/workflows",
    headers=HEADERS,
    json=workflow,
    timeout=30,
    verify=False
)
print(f"Status: {r.status_code}")
if r.status_code in (200, 201):
    data = r.json()
    wf_id = data.get("id", "")
    print(f"Workflow ID: {wf_id}")
    print(f"URL: {N8N_URL}/workflow/{wf_id}")
    print(f"\nPENDIENTE: Configurar credencial PostgreSQL en n8n UI")
    print(f"  Node 'Query DB' necesita credencial Postgres:")
    print(f"  Host: 76.13.71.141 | Port: 5434 | DB: jurisprudencia")
    print(f"  User: juris_admin | Pass: JuR1sPrud3nc1a_2026!")
else:
    print(f"Error: {r.text[:500]}")
