const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const fs = require("fs");
const path = require("path");
const { Pool } = require("pg");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = process.env.PORT || 3001;

// ==================================================
// STOCKAGE
// ==================================================

const USE_POSTGRES = !!process.env.DATABASE_URL;

const PUBLIC_FILE =
    path.join(__dirname, "messages.json");

const PRIVATE_FILE =
    path.join(__dirname, "private_messages.json");


// ==================================================
// DONNÉES LOCALES DE SECOURS
// ==================================================

let publicMessages = [];
let privateMessages = [];


// ==================================================
// UTILISATEURS EN LIGNE
// ==================================================

const users = new Map();


// ==================================================
// POSTGRESQL
// ==================================================

const pool = USE_POSTGRES
    ? new Pool({
        connectionString:
            process.env.DATABASE_URL,

        ssl:
            process.env.NODE_ENV === "production"
                ? { rejectUnauthorized: false }
                : false
    })
    : null;


// ==================================================
// CHARGEMENT LOCAL
// ==================================================

function chargerFichier(
    fichier
) {

    if (!fs.existsSync(fichier)) {
        return [];
    }

    try {

        const contenu =
            fs.readFileSync(
                fichier,
                "utf8"
            );

        const donnees =
            JSON.parse(contenu);

        return Array.isArray(donnees)
            ? donnees
            : [];

    } catch {

        return [];

    }
}


if (!USE_POSTGRES) {

    publicMessages =
        chargerFichier(
            PUBLIC_FILE
        );

    privateMessages =
        chargerFichier(
            PRIVATE_FILE
        );
}


// ==================================================
// CRÉER LES TABLES POSTGRESQL
// ==================================================

async function initialiserDatabase() {

    if (!pool) {
        return;
    }

    await pool.query(`
        CREATE TABLE IF NOT EXISTS public_messages (
            id SERIAL PRIMARY KEY,
            pseudo TEXT NOT NULL,
            text TEXT NOT NULL,
            time TEXT NOT NULL,
            sender_id TEXT
        )
    `);


    await pool.query(`
        CREATE TABLE IF NOT EXISTS private_messages (
            id SERIAL PRIMARY KEY,
            conversation_id TEXT NOT NULL,
            sender_pseudo TEXT NOT NULL,
            receiver_pseudo TEXT NOT NULL,
            text TEXT NOT NULL,
            time TEXT NOT NULL
        )
    `);

    console.log(
        "PostgreSQL : tables BARONI prêtes."
    );
}


// ==================================================
// OBTENIR LES MESSAGES PUBLICS
// ==================================================

async function obtenirMessagesPublics() {

    if (!pool) {

        return publicMessages;

    }


    const result =
        await pool.query(`
            SELECT
                pseudo,
                text,
                time,
                sender_id AS "senderId"
            FROM public_messages
            ORDER BY id ASC
        `);


    return result.rows;
}


// ==================================================
// OBTENIR UNE CONVERSATION PRIVÉE
// ==================================================

async function obtenirMessagesPrives(
    conversationId
) {

    if (!pool) {

        return privateMessages.filter(
            message =>
                message.conversationId
                ===
                conversationId
        );

    }


    const result =
        await pool.query(
            `
            SELECT
                conversation_id AS "conversationId",
                sender_pseudo AS "senderPseudo",
                receiver_pseudo AS "receiverPseudo",
                text,
                time
            FROM private_messages
            WHERE conversation_id = $1
            ORDER BY id ASC
            `,
            [conversationId]
        );


    return result.rows;
}


// ==================================================
// SAUVEGARDER MESSAGE PUBLIC
// ==================================================

async function sauvegarderMessagePublic(
    message
) {

    if (!pool) {

        publicMessages.push(
            message
        );


        fs.writeFileSync(
            PUBLIC_FILE,
            JSON.stringify(
                publicMessages,
                null,
                2
            ),
            "utf8"
        );

        return;
    }


    await pool.query(
        `
        INSERT INTO public_messages
        (
            pseudo,
            text,
            time,
            sender_id
        )
        VALUES ($1, $2, $3, $4)
        `,
        [
            message.pseudo,
            message.text,
            message.time,
            message.senderId
        ]
    );
}


// ==================================================
// SAUVEGARDER MESSAGE PRIVÉ
// ==================================================

async function sauvegarderMessagePrive(
    message
) {

    if (!pool) {

        privateMessages.push(
            message
        );


        fs.writeFileSync(
            PRIVATE_FILE,
            JSON.stringify(
                privateMessages,
                null,
                2
            ),
            "utf8"
        );

        return;
    }


    await pool.query(
        `
        INSERT INTO private_messages
        (
            conversation_id,
            sender_pseudo,
            receiver_pseudo,
            text,
            time
        )
        VALUES ($1, $2, $3, $4, $5)
        `,
        [
            message.conversationId,
            message.senderPseudo,
            message.receiverPseudo,
            message.text,
            message.time
        ]
    );
}


// ==================================================
// PAGE BARONI
// ==================================================

app.get(
    "/",
    (req, res) => {

        res.sendFile(
            path.join(
                __dirname,
                "index.html"
            )
        );

    }
);


// ==================================================
// LISTE DES UTILISATEURS
// ==================================================

function envoyerListeUtilisateurs() {

    const liste =
        Array.from(
            users.values()
        );


    io.emit(
        "liste_utilisateurs",
        liste
    );


    io.emit(
        "online_count",
        liste.length
    );
}


// ==================================================
// TROUVER SOCKET PAR PSEUDO
// ==================================================

function trouverSocket(
    pseudo
) {

    const recherche =
        String(pseudo)
            .trim()
            .toLowerCase();


    for (
        const [socketId, nom]
        of users.entries()
    ) {

        if (
            String(nom)
                .trim()
                .toLowerCase()
            ===
            recherche
        ) {

            return socketId;

        }

    }


    return null;
}


// ==================================================
// ID CONVERSATION PRIVÉE
// ==================================================

function conversationId(
    a,
    b
) {

    const noms = [

        String(a)
            .trim()
            .toLowerCase(),

        String(b)
            .trim()
            .toLowerCase()

    ];


    noms.sort();


    return (
        noms[0]
        +
        "__"
        +
        noms[1]
    );
}


// ==================================================
// SOCKET.IO
// ==================================================

io.on(
    "connection",
    (socket) => {

        console.log(
            "Utilisateur connecté :",
            socket.id
        );


        // ==========================================
        // PSEUDO
        // ==========================================

        socket.on(
            "register_pseudo",
            async (pseudo) => {

                try {

                    pseudo =
                        String(
                            pseudo ||
                            "Utilisateur"
                        ).trim();


                    if (!pseudo) {

                        pseudo =
                            "Utilisateur";

                    }


                    users.set(
                        socket.id,
                        pseudo
                    );


                    envoyerListeUtilisateurs();


                    const historique =
                        await obtenirMessagesPublics();


                    socket.emit(
                        "chat_history",
                        historique
                    );


                } catch (error) {

                    console.error(
                        "Erreur register_pseudo :",
                        error
                    );

                }

            }
        );


        // ==========================================
        // MESSAGE PUBLIC
        // ==========================================

        socket.on(
            "chat_message",
            async (data) => {

                try {

                    const pseudo =
                        users.get(
                            socket.id
                        )
                        ||
                        "Utilisateur";


                    const text =
                        String(
                            data?.text ||
                            ""
                        ).trim();


                    if (!text) {
                        return;
                    }


                    const message = {

                        type: "public",

                        pseudo: pseudo,

                        text: text,

                        time:
                            new Date()
                                .toLocaleTimeString(
                                    "fr-FR",
                                    {
                                        hour:
                                            "2-digit",

                                        minute:
                                            "2-digit"
                                    }
                                ),

                        senderId:
                            socket.id
                    };


                    await sauvegarderMessagePublic(
                        message
                    );


                    io.emit(
                        "chat_message",
                        message
                    );


                } catch (error) {

                    console.error(
                        "Erreur message public :",
                        error
                    );

                }

            }
        );


        // ==========================================
        // OUVRIR CHAT PRIVÉ
        // ==========================================

        socket.on(
            "open_private_chat",
            async (targetPseudo) => {

                try {

                    const myPseudo =
                        users.get(
                            socket.id
                        );


                    if (!myPseudo) {
                        return;
                    }


                    targetPseudo =
                        String(
                            targetPseudo ||
                            ""
                        ).trim();


                    if (!targetPseudo) {
                        return;
                    }


                    const id =
                        conversationId(
                            myPseudo,
                            targetPseudo
                        );


                    const history =
                        await obtenirMessagesPrives(
                            id
                        );


                    socket.emit(
                        "private_history",
                        {

                            conversationId:
                                id,

                            targetPseudo:
                                targetPseudo,

                            messages:
                                history
                        }
                    );


                } catch (error) {

                    console.error(
                        "Erreur ouverture privé :",
                        error
                    );

                }

            }
        );


        // ==========================================
        // MESSAGE PRIVÉ
        // ==========================================

        socket.on(
            "private_message",
            async (data) => {

                try {

                    const senderPseudo =
                        users.get(
                            socket.id
                        );


                    if (!senderPseudo) {
                        return;
                    }


                    const receiverPseudo =
                        String(
                            data?.receiverPseudo ||
                            ""
                        ).trim();


                    const text =
                        String(
                            data?.text ||
                            ""
                        ).trim();


                    if (
                        !receiverPseudo ||
                        !text
                    ) {
                        return;
                    }


                    const id =
                        conversationId(
                            senderPseudo,
                            receiverPseudo
                        );


                    const message = {

                        type: "private",

                        conversationId:
                            id,

                        senderPseudo:
                            senderPseudo,

                        receiverPseudo:
                            receiverPseudo,

                        text:
                            text,

                        time:
                            new Date()
                                .toLocaleTimeString(
                                    "fr-FR",
                                    {
                                        hour:
                                            "2-digit",

                                        minute:
                                            "2-digit"
                                    }
                                )
                    };


                    await sauvegarderMessagePrive(
                        message
                    );


                    // Expéditeur

                    socket.emit(
                        "private_message",
                        message
                    );


                    // Destinataire

                    const targetSocket =
                        trouverSocket(
                            receiverPseudo
                        );


                    if (targetSocket) {

                        io.to(
                            targetSocket
                        ).emit(
                            "private_message",
                            message
                        );

                    }


                } catch (error) {

                    console.error(
                        "Erreur message privé :",
                        error
                    );

                }

            }
        );


        // ==========================================
        // DÉCONNEXION
        // ==========================================

        socket.on(
            "disconnect",
            () => {

                const pseudo =
                    users.get(
                        socket.id
                    );


                console.log(
                    "Utilisateur déconnecté :",
                    pseudo ||
                    socket.id
                );


                users.delete(
                    socket.id
                );


                envoyerListeUtilisateurs();

            }
        );

    }
);


// ==================================================
// DÉMARRAGE
// ==================================================

async function demarrer() {

    try {

        await initialiserDatabase();


        server.listen(
            PORT,
            () => {

                console.log(
                    `BARONI démarré sur le port ${PORT}`
                );


                if (USE_POSTGRES) {

                    console.log(
                        "Stockage : PostgreSQL"
                    );

                } else {

                    console.log(
                        "Stockage : fichiers locaux"
                    );

                }

            }
        );


    } catch (error) {

        console.error(
            "Impossible de démarrer BARONI :",
            error
        );


        process.exit(1);

    }

}


demarrer();