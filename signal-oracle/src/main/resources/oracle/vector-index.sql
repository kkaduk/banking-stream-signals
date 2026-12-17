-- Optional. Install separately with vector memory configured on the Oracle instance.
CREATE VECTOR INDEX bs_graph_embedding_hnsw ON bs_graph_embedding (embedding)
    ORGANIZATION INMEMORY NEIGHBOR GRAPH
    DISTANCE COSINE
    WITH TARGET ACCURACY 90;
