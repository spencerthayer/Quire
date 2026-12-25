CREATE VIRTUAL TABLE article_search USING fts5(
    title,
    author,
    extracted_content,
    content='articles',
    content_rowid='id',
    tokenize='unicode61'
);

INSERT INTO article_search(article_search) VALUES ('rebuild');

CREATE TRIGGER articles_search_insert AFTER INSERT ON articles BEGIN
    INSERT INTO article_search(rowid, title, author, extracted_content)
    VALUES (new.id, new.title, new.author, new.extracted_content);
END;

CREATE TRIGGER articles_search_delete AFTER DELETE ON articles BEGIN
    INSERT INTO article_search(article_search, rowid, title, author, extracted_content)
    VALUES ('delete', old.id, old.title, old.author, old.extracted_content);
END;

CREATE TRIGGER articles_search_update AFTER UPDATE OF title, author, extracted_content ON articles BEGIN
    INSERT INTO article_search(article_search, rowid, title, author, extracted_content)
    VALUES ('delete', old.id, old.title, old.author, old.extracted_content);
    INSERT INTO article_search(rowid, title, author, extracted_content)
    VALUES (new.id, new.title, new.author, new.extracted_content);
END;
