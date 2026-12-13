package integrationtests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/pinecone-io/go-pinecone/v3/pinecone"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/qdrant/go-client/qdrant"
)

const (
	pineconeControlPlane = "https://api.pinecone.io"
	pineconeAPIVersion   = "2026-07"
	sparseVectorName     = "sparse_vector"
)

// Each test creates its own Pinecone index and deletes it after the test.

// TestMigrateFromPineconeVectors reads a dense and a sparse index through the vectors API.
func TestMigrateFromPineconeVectors(t *testing.T) {
	ctx := context.Background()
	apiKey := pineconeAPIKey(t)
	client, err := pinecone.NewClient(pinecone.NewClientParams{ApiKey: apiKey})
	require.NoError(t, err)

	for _, tc := range []struct {
		vectorType string
		metric     pinecone.IndexMetric
		namespace  string
	}{
		// A namespace other than the default one checks --pinecone.namespace.
		{"dense", pinecone.Euclidean, "migration-test"},
		{"sparse", pinecone.Dotproduct, ""},
	} {
		t.Run(tc.vectorType, func(t *testing.T) {
			index := createVectorIndex(ctx, t, client, tc.vectorType, tc.metric)
			indexConn, err := client.Index(pinecone.NewIndexConnParams{Host: index.Host, Namespace: tc.namespace})
			require.NoError(t, err)
			ids, vectors := createTestData(t, tc.vectorType == "sparse")
			_, err = indexConn.UpsertVectors(ctx, vectors)
			require.NoError(t, err)
			// The index stats can count the vectors before list and fetch return them.
			require.Eventually(t, func() bool {
				return vectorsReadable(ctx, indexConn) == totalEntries
			}, 2*time.Minute, 2*time.Second, "the vectors of index %q are not readable", index.Name)

			qdrantClient, qdrantHost, qdrantPort := startQdrant(ctx, t)
			runMigrationBinary(t, pineconeArgs(apiKey, index.Name, index.Host, qdrantHost, qdrantPort, "--pinecone.namespace="+tc.namespace))

			points := scrollPoints(ctx, t, qdrantClient)
			for i, id := range ids {
				point, ok := points[id]
				require.True(t, ok, "point for vector %q not found", id)
				require.Equal(t, vectors[i].Metadata.Fields["source"].GetStringValue(), point.Payload["source"].GetStringValue())
				if sparse := vectors[i].SparseValues; sparse != nil {
					requireSparseEqual(t, sparse.Indices, sparse.Values, point.Vectors.GetVectors().GetVectors()[sparseVectorName].GetSparseVector())
				} else {
					require.InDeltaSlice(t, *vectors[i].Values, point.Vectors.GetVector().GetDenseVector().GetData(), 1e-6)
				}
			}
		})
	}
}

// TestMigrateFromPineconeDocuments creates an index with a document schema, which the migration reads
// through the documents API.
func TestMigrateFromPineconeDocuments(t *testing.T) {
	ctx := context.Background()
	apiKey := pineconeAPIKey(t)

	index := createDocumentIndex(ctx, t, apiKey, map[string]any{
		"title":     map[string]any{"type": "string", "full_text_search": map[string]any{}},
		"body":      map[string]any{"type": "string", "full_text_search": map[string]any{}},
		"embedding": map[string]any{"type": "dense_vector", "dimension": dimension, "metric": "cosine"},
		"sparse":    map[string]any{"type": "sparse_vector"},
	})

	// Only documents with an even number have a sparse vector.
	documents := make([]map[string]any, totalEntries)
	for i := range documents {
		documents[i] = map[string]any{
			"_id":       fmt.Sprintf("doc-%03d", i),
			"title":     fmt.Sprintf("title %d", i),
			"body":      fmt.Sprintf("body of document %d", i),
			"embedding": randFloat32Values(dimension),
			"year":      2000 + i,
			"tags":      []string{fmt.Sprintf("tag-%d", i%3)},
		}
		if i%2 == 0 {
			documents[i]["sparse"] = map[string]any{
				"indices": []uint32{uint32(i), uint32(i) + 100, uint32(i) + 200},
				"values":  randFloat32Values(3),
			}
		}
	}
	upsertDocuments(ctx, t, apiKey, index, documents)

	qdrantClient, qdrantHost, qdrantPort := startQdrant(ctx, t)
	runMigrationBinary(t, pineconeArgs(apiKey, index.Name, index.Host, qdrantHost, qdrantPort))

	info, err := qdrantClient.GetCollectionInfo(ctx, testCollectionName)
	require.NoError(t, err)
	dense := info.GetConfig().GetParams().GetVectorsConfig().GetParamsMap().GetMap()
	require.Len(t, dense, 1)
	require.Equal(t, uint64(dimension), dense["embedding"].GetSize())
	require.Equal(t, qdrant.Distance_Cosine, dense["embedding"].GetDistance())
	require.Contains(t, info.GetConfig().GetParams().GetSparseVectorsConfig().GetMap(), "sparse")
	for _, field := range []string{"title", "body"} {
		require.Equal(t, qdrant.PayloadSchemaType_Text, info.GetPayloadSchema()[field].GetDataType(), "text index on %q", field)
	}

	points := scrollPoints(ctx, t, qdrantClient)
	for i, document := range documents {
		point, ok := points[document["_id"].(string)]
		require.True(t, ok, "point for document %q not found", document["_id"])

		require.Equal(t, document["title"], point.Payload["title"].GetStringValue())
		require.Equal(t, document["body"], point.Payload["body"].GetStringValue())
		require.InDelta(t, float64(2000+i), point.Payload["year"].GetDoubleValue(), 0)
		require.Equal(t, document["tags"].([]string)[0], point.Payload["tags"].GetListValue().GetValues()[0].GetStringValue())
		require.NotContains(t, point.Payload, "embedding")
		require.NotContains(t, point.Payload, "sparse")

		vectors := point.Vectors.GetVectors().GetVectors()
		expected := normalizedVector(document["embedding"].([]float32))
		require.InDeltaSlice(t, expected, vectors["embedding"].GetDenseVector().GetData(), 1e-5)

		sparse, ok := document["sparse"].(map[string]any)
		if !ok {
			require.NotContains(t, vectors, "sparse", "document %q has no sparse vector", document["_id"])
			continue
		}
		requireSparseEqual(t, sparse["indices"].([]uint32), sparse["values"].([]float32), vectors["sparse"].GetSparseVector())
	}
}

// pineconeEmbedConfig is the resolved embedding configuration of a string field, as the index description returns it.
type pineconeEmbedConfig struct {
	Model           string         `json:"model"`
	Dimension       int            `json:"dimension"`
	Metric          string         `json:"metric"`
	WriteParameters map[string]any `json:"write_parameters"`
}

// TestMigrateFromPineconeEmbeddedDocuments migrates a string field that Pinecone embeds itself with a dense and
// a sparse model. Pinecone does not return these vectors: the migration leaves them empty by default,
// and embeds the text again with --pinecone.embed pinecone.
func TestMigrateFromPineconeEmbeddedDocuments(t *testing.T) {
	ctx := context.Background()
	apiKey := pineconeAPIKey(t)

	// The default models of the field keep the test independent of the model names.
	index := createDocumentIndex(ctx, t, apiKey, map[string]any{
		"body": map[string]any{"type": "string", "embed": map[string]any{}, "sparse_embed": map[string]any{}},
	})
	var description struct {
		Schema struct {
			Fields map[string]struct {
				Embed       *pineconeEmbedConfig `json:"embed"`
				SparseEmbed *pineconeEmbedConfig `json:"sparse_embed"`
			} `json:"fields"`
		} `json:"schema"`
	}
	require.NoError(t, pineconeREST(ctx, apiKey, http.MethodGet, pineconeControlPlane+"/indexes/"+index.Name, nil, &description))
	dense := description.Schema.Fields["body"].Embed
	sparse := description.Schema.Fields["body"].SparseEmbed
	require.NotNil(t, dense, "the index description has no dense embedding for 'body'")
	require.NotNil(t, sparse, "the index description has no sparse embedding for 'body'")

	documents := make([]map[string]any, totalEntries)
	for i := range documents {
		documents[i] = map[string]any{
			"_id":  fmt.Sprintf("doc-%03d", i),
			"body": fmt.Sprintf("Document %d is about the number %d and the color %s.", i, i*7, []string{"red", "green", "blue"}[i%3]),
		}
	}
	upsertDocuments(ctx, t, apiKey, index, documents)

	qdrantClient, qdrantHost, qdrantPort := startQdrant(ctx, t)

	// The default copies the text and leaves the vectors empty.
	runMigrationBinary(t, pineconeArgs(apiKey, index.Name, index.Host, qdrantHost, qdrantPort))

	info, err := qdrantClient.GetCollectionInfo(ctx, testCollectionName)
	require.NoError(t, err)
	denseParams := info.GetConfig().GetParams().GetVectorsConfig().GetParamsMap().GetMap()
	require.Len(t, denseParams, 1)
	require.Equal(t, uint64(dense.Dimension), denseParams["body"].GetSize())
	distances := map[string]qdrant.Distance{"cosine": qdrant.Distance_Cosine, "euclidean": qdrant.Distance_Euclid, "dotproduct": qdrant.Distance_Dot}
	require.Equal(t, distances[dense.Metric], denseParams["body"].GetDistance())
	// A field with a dense and a sparse embedding gets a separate name for the sparse vector.
	sparseParams := info.GetConfig().GetParams().GetSparseVectorsConfig().GetMap()
	require.Len(t, sparseParams, 1)
	require.Contains(t, sparseParams, "body_sparse")

	points := scrollPoints(ctx, t, qdrantClient)
	for _, document := range documents {
		point, ok := points[document["_id"].(string)]
		require.True(t, ok, "point for document %q not found", document["_id"])
		require.Equal(t, document["body"], point.Payload["body"].GetStringValue())
		require.Empty(t, point.Vectors.GetVectors().GetVectors(), "document %q", document["_id"])
	}

	// --pinecone.embed pinecone fills the vectors of the existing collection.
	runMigrationBinary(t, pineconeArgs(apiKey, index.Name, index.Host, qdrantHost, qdrantPort, "--pinecone.embed=pinecone"))

	points = scrollPoints(ctx, t, qdrantClient)
	for _, document := range documents {
		point := points[document["_id"].(string)]
		require.Equal(t, document["body"], point.Payload["body"].GetStringValue())
		vectors := point.Vectors.GetVectors().GetVectors()
		require.Len(t, vectors["body"].GetDenseVector().GetData(), dense.Dimension, "document %q", document["_id"])
		require.NotEmpty(t, vectors["body_sparse"].GetSparseVector().GetIndices(), "document %q", document["_id"])
	}

	// Pinecone embeds the text of documents as passages, so the migrated vectors must match passage embeddings.
	sample := []string{documents[0]["_id"].(string), documents[totalEntries/2]["_id"].(string), documents[totalEntries-1]["_id"].(string)}
	texts := make([]string, len(sample))
	for i, id := range sample {
		texts[i] = points[id].Payload["body"].GetStringValue()
	}
	expectedDense := pineconeEmbedPassages(ctx, t, apiKey, dense, texts)
	expectedSparse := pineconeEmbedPassages(ctx, t, apiKey, sparse, texts)
	for i, id := range sample {
		vectors := points[id].Vectors.GetVectors().GetVectors()
		actual := normalizedVector(vectors["body"].GetDenseVector().GetData())
		require.InDeltaSlice(t, normalizedVector(expectedDense[i].Values), actual, 1e-3, "dense vector of %q", id)

		actualSparse := vectors["body_sparse"].GetSparseVector()
		require.ElementsMatch(t, expectedSparse[i].SparseIndices, actualSparse.GetIndices(), "sparse vector of %q", id)
		actualValues := make(map[uint32]float32, len(actualSparse.GetIndices()))
		for j, index := range actualSparse.GetIndices() {
			actualValues[index] = actualSparse.GetValues()[j]
		}
		// The sparse model returns half-precision values, whose last bit can change with the batch.
		for j, index := range expectedSparse[i].SparseIndices {
			require.InEpsilon(t, expectedSparse[i].SparseValues[j], actualValues[index], 1e-2, "sparse vector of %q", id)
		}
	}
}

type pineconeDocumentIndex struct {
	Name string
	Host string
}

// createDocumentIndex creates an index with a document schema and deletes it after the test.
func createDocumentIndex(ctx context.Context, t *testing.T, apiKey string, fields map[string]any) pineconeDocumentIndex {
	t.Helper()
	name := fmt.Sprintf("migration-test-%d", rand.Int())
	require.NoError(t, pineconeREST(ctx, apiKey, http.MethodPost, pineconeControlPlane+"/indexes", map[string]any{
		"name":   name,
		"schema": map[string]any{"fields": fields},
	}, nil))
	t.Cleanup(func() {
		require.NoError(t, pineconeREST(context.WithoutCancel(ctx), apiKey, http.MethodDelete, pineconeControlPlane+"/indexes/"+name, nil, nil))
	})

	var index struct {
		Host   string `json:"host"`
		Status struct {
			Ready bool `json:"ready"`
		} `json:"status"`
	}
	require.Eventually(t, func() bool {
		err := pineconeREST(ctx, apiKey, http.MethodGet, pineconeControlPlane+"/indexes/"+name, nil, &index)
		return err == nil && index.Status.Ready
	}, 5*time.Minute, 2*time.Second, "index %q is not ready", name)
	return pineconeDocumentIndex{Name: name, Host: index.Host}
}

// upsertDocuments writes the documents to the default namespace and waits until they are readable.
func upsertDocuments(ctx context.Context, t *testing.T, apiKey string, index pineconeDocumentIndex, documents []map[string]any) {
	t.Helper()
	documentsURL := "https://" + index.Host + "/namespaces/__default__/documents/"
	// Indexes that embed a field server-side accept at most 96 documents per upsert.
	for start := 0; start < len(documents); start += 96 {
		batch := documents[start:min(start+96, len(documents))]
		require.NoError(t, pineconeREST(ctx, apiKey, http.MethodPost, documentsURL+"upsert", map[string]any{"documents": batch}, nil))
	}

	// The index stats can count the documents before list and fetch return them.
	require.Eventually(t, func() bool {
		return documentsReadable(ctx, apiKey, documentsURL) == len(documents)
	}, 2*time.Minute, 2*time.Second, "the documents of index %q are not readable", index.Name)
}

// documentsReadable returns how many documents both list and fetch return, as the migration reads them.
func documentsReadable(ctx context.Context, apiKey, documentsURL string) int {
	readable := 0
	token := ""
	for {
		body := map[string]any{"limit": 100}
		if token != "" {
			body["pagination_token"] = token
		}
		var list struct {
			Documents []struct {
				ID string `json:"_id"`
			} `json:"documents"`
			Pagination struct {
				Next string `json:"next"`
			} `json:"pagination"`
		}
		if err := pineconeREST(ctx, apiKey, http.MethodPost, documentsURL+"list", body, &list); err != nil || len(list.Documents) == 0 {
			return readable
		}
		ids := make([]string, len(list.Documents))
		for i, document := range list.Documents {
			ids[i] = document.ID
		}
		var fetched struct {
			Documents map[string]any `json:"documents"`
		}
		if err := pineconeREST(ctx, apiKey, http.MethodPost, documentsURL+"fetch", map[string]any{"ids": ids}, &fetched); err != nil {
			return readable
		}
		readable += len(fetched.Documents)
		if token = list.Pagination.Next; token == "" {
			return readable
		}
	}
}

// vectorsReadable returns how many vectors both list and fetch return, as the migration reads them.
func vectorsReadable(ctx context.Context, indexConn *pinecone.IndexConnection) int {
	readable := 0
	var token *string
	for {
		list, err := indexConn.ListVectors(ctx, &pinecone.ListVectorsRequest{Limit: qdrant.PtrOf(uint32(100)), PaginationToken: token})
		if err != nil || len(list.VectorIds) == 0 {
			return readable
		}
		ids := make([]string, len(list.VectorIds))
		for i, id := range list.VectorIds {
			ids[i] = *id
		}
		fetched, err := indexConn.FetchVectors(ctx, ids)
		if err != nil {
			return readable
		}
		readable += len(fetched.Vectors)
		if token = list.NextPaginationToken; token == nil || *token == "" {
			return readable
		}
	}
}

type pineconeEmbedding struct {
	Values        []float32 `json:"values"`
	SparseIndices []uint32  `json:"sparse_indices"`
	SparseValues  []float32 `json:"sparse_values"`
}

// pineconeEmbedPassages embeds the texts with the model and write parameters of a field, as passages.
func pineconeEmbedPassages(ctx context.Context, t *testing.T, apiKey string, config *pineconeEmbedConfig, texts []string) []pineconeEmbedding {
	t.Helper()
	parameters := map[string]any{"input_type": "passage"}
	for key, value := range config.WriteParameters {
		parameters[key] = value
	}
	if config.Dimension > 0 {
		parameters["dimension"] = config.Dimension
	}
	inputs := make([]map[string]string, len(texts))
	for i, text := range texts {
		inputs[i] = map[string]string{"text": text}
	}
	var response struct {
		Data []pineconeEmbedding `json:"data"`
	}
	body := map[string]any{"model": config.Model, "parameters": parameters, "inputs": inputs}
	require.NoError(t, pineconeREST(ctx, apiKey, http.MethodPost, pineconeControlPlane+"/embed", body, &response))
	require.Len(t, response.Data, len(texts))
	return response.Data
}

func pineconeAPIKey(t *testing.T) string {
	t.Helper()
	apiKey := os.Getenv("PINECONE_API_KEY")
	if apiKey == "" {
		t.Skip("Skipping Pinecone test. PINECONE_API_KEY not set")
	}
	return apiKey
}

// createVectorIndex creates a serverless vector index and deletes it after the test.
func createVectorIndex(ctx context.Context, t *testing.T, client *pinecone.Client, vectorType string, metric pinecone.IndexMetric) *pinecone.Index {
	t.Helper()
	request := &pinecone.CreateServerlessIndexRequest{
		Name:       fmt.Sprintf("migration-test-%d", rand.Int()),
		Cloud:      pinecone.Aws,
		Region:     "us-east-1",
		Metric:     &metric,
		VectorType: &vectorType,
	}
	if vectorType == "dense" {
		request.Dimension = qdrant.PtrOf(int32(dimension))
	}
	_, err := client.CreateServerlessIndex(ctx, request)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, client.DeleteIndex(context.WithoutCancel(ctx), request.Name))
	})

	var index *pinecone.Index
	require.Eventually(t, func() bool {
		index, err = client.DescribeIndex(ctx, request.Name)
		return err == nil && index.Status.Ready
	}, 5*time.Minute, 2*time.Second, "index %q is not ready", request.Name)
	return index
}

func pineconeArgs(apiKey, indexName, indexHost, qdrantHost string, qdrantPort int, extra ...string) []string {
	return append([]string{
		"pinecone",
		fmt.Sprintf("--pinecone.index-name=%s", indexName),
		// The host has no scheme, as Pinecone returns it.
		fmt.Sprintf("--pinecone.index-host=%s", indexHost),
		fmt.Sprintf("--pinecone.api-key=%s", apiKey),
		fmt.Sprintf("--qdrant.url=http://%s:%d", qdrantHost, qdrantPort),
		fmt.Sprintf("--qdrant.collection=%s", testCollectionName),
		fmt.Sprintf("--qdrant.api-key=%s", qdrantAPIKey),
		fmt.Sprintf("--qdrant.id-field=%s", idField),
		"--migration.batch-size=7",
	}, extra...)
}

// scrollPoints returns all points of the test collection by their Pinecone ID.
func scrollPoints(ctx context.Context, t *testing.T, client *qdrant.Client) map[string]*qdrant.RetrievedPoint {
	t.Helper()
	points, err := client.Scroll(ctx, &qdrant.ScrollPoints{
		CollectionName: testCollectionName,
		Limit:          qdrant.PtrOf(uint32(totalEntries + 1)),
		WithPayload:    qdrant.NewWithPayload(true),
		WithVectors:    qdrant.NewWithVectors(true),
	})
	require.NoError(t, err)
	require.Len(t, points, totalEntries)

	byID := make(map[string]*qdrant.RetrievedPoint, len(points))
	for _, point := range points {
		byID[point.Payload[idField].GetStringValue()] = point
	}
	return byID
}

// requireSparseEqual compares sparse vectors by index, because the order of the indices can change.
func requireSparseEqual(t *testing.T, indices []uint32, values []float32, actual *qdrant.SparseVector) {
	t.Helper()
	require.ElementsMatch(t, indices, actual.GetIndices())
	actualValues := make(map[uint32]float32, len(actual.GetIndices()))
	for i, index := range actual.GetIndices() {
		actualValues[index] = actual.GetValues()[i]
	}
	for i, index := range indices {
		require.InDelta(t, values[i], actualValues[index], 1e-6)
	}
}

func startQdrant(ctx context.Context, t *testing.T) (*qdrant.Client, string, int) {
	t.Helper()
	container := qdrantContainer(ctx, t, qdrantAPIKey)
	t.Cleanup(func() {
		require.NoError(t, container.Terminate(ctx))
	})
	host, err := container.Host(ctx)
	require.NoError(t, err)
	port, err := container.MappedPort(ctx, qdrantGRPCPort)
	require.NoError(t, err)
	client, err := qdrant.NewClient(&qdrant.Config{
		Host:                   host,
		Port:                   int(port.Num()),
		APIKey:                 qdrantAPIKey,
		SkipCompatibilityCheck: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, client.Close())
	})
	return client, host, int(port.Num())
}

// pineconeREST sends a request to the Pinecone REST API, which the Go client of this module does not
// support for indexes with a document schema.
func pineconeREST(ctx context.Context, apiKey, method, url string, body, out any) error {
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Api-Key", apiKey)
	req.Header.Set("X-Pinecone-API-Version", pineconeAPIVersion)
	req.Header.Set("Content-Type", "application/json")

	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode >= 300 {
		return fmt.Errorf("%s %s returned status %d: %s", method, url, res.StatusCode, data)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(data, out)
}

func createTestData(t *testing.T, isSparse bool) ([]string, []*pinecone.Vector) {
	ids := make([]string, totalEntries)
	vectors := make([]*pinecone.Vector, totalEntries)
	for i := range vectors {
		ids[i] = fmt.Sprintf("%d", i+1)
		metadata, err := structpb.NewStruct(map[string]any{"source": fmt.Sprintf("test%d", i+1)})
		require.NoError(t, err)
		vectors[i] = &pinecone.Vector{Id: ids[i], Metadata: metadata}
		if isSparse {
			vectors[i].SparseValues = &pinecone.SparseValues{Indices: randIndices(5), Values: randFloat32Values(5)}
		} else {
			dense := randFloat32Values(dimension)
			vectors[i].Values = &dense
		}
	}
	return ids, vectors
}
