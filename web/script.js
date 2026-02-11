// script.js implements the frontend logic for GopherClaw

document.addEventListener('DOMContentLoaded', () => {
    const messagesEl = document.getElementById('messages');
    const form = document.getElementById('chat-form');
    const input = document.getElementById('text');

    // Render a single message. The role determines the styling.
    function renderMessage(role, content) {
        const div = document.createElement('div');
        div.classList.add('message', role);
        div.textContent = content;
        messagesEl.appendChild(div);
    }

    // Fetch and display the conversation history.
    async function loadHistory() {
        try {
            const res = await fetch('/api/messages');
            let messages = await res.json();
            
            // Safety: If backend returns null, default to empty array
            messages = messages || []; 
            
            messagesEl.innerHTML = '';
            for (const msg of messages) {
                renderMessage(msg.role, msg.content);
            }
            messagesEl.scrollTop = messagesEl.scrollHeight;
        } catch (err) {
            console.error("History Error:", err);
        }
    }

    // Send a message to the backend and handle the response.
    async function sendMessage(text) {
        renderMessage('user', text);
        messagesEl.scrollTop = messagesEl.scrollHeight;
        try {
            const res = await fetch('/api/message', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ text }),
            });
            if (!res.ok) {
                const err = await res.text();
                renderMessage('assistant', `Error: ${err}`);
                messagesEl.scrollTop = messagesEl.scrollHeight;
                return;
            }
            const data = await res.json();
            renderMessage('assistant', data.response);
            messagesEl.scrollTop = messagesEl.scrollHeight;
        } catch (err) {
            console.error(err);
            renderMessage('assistant', 'Error contacting server');
            messagesEl.scrollTop = messagesEl.scrollHeight;
        }
    }

    // Handle form submission.
    form.addEventListener('submit', (e) => {
        e.preventDefault();
        const text = input.value.trim();
        if (!text) return;
        input.value = '';
        sendMessage(text);
    });

    // Load history on start.
    loadHistory();

    // --- Task management ---
    const taskListEl = document.getElementById('task-list');
    const taskForm = document.getElementById('task-form');
    const taskTitleInput = document.getElementById('task-title');

    // Render a single task item.
    function renderTask(task) {
        const li = document.createElement('li');
        li.textContent = `${task.title} [${task.status}]`;
        taskListEl.appendChild(li);
    }

    // Load tasks from the API.
    async function loadTasks() {
        try {
            const res = await fetch('/api/tasks');
            if (!res.ok) throw new Error('failed to load tasks');
            const tasks = await res.json();
            taskListEl.innerHTML = '';
            for (const t of tasks) {
                renderTask(t);
            }
        } catch (err) {
            console.error(err);
        }
    }

    // Create a new task via the API.
    async function createTask(title) {
        try {
            const res = await fetch('/api/tasks', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ title }),
            });
            if (!res.ok) {
                const err = await res.text();
                alert(`Error creating task: ${err}`);
                return;
            }
            const task = await res.json();
            renderTask(task);
        } catch (err) {
            console.error(err);
            alert('Error creating task');
        }
    }

    // Handle task form submission.
    taskForm.addEventListener('submit', (e) => {
        e.preventDefault();
        const title = taskTitleInput.value.trim();
        if (!title) return;
        taskTitleInput.value = '';
        createTask(title);
    });

    loadTasks();
});