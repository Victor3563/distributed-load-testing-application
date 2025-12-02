Тут будут описан весь тот трындец что я сделал, так как боюсь что для этого нужна инструкция

.proto файлы хранятся в api/proto

сгенерированный Go-код в gen/

Ща будет магия, в proto/ описали структуры общения, а дальше код сгенерится сам с помощью команды:

protoc \
  --go_out=gen \
  --go_opt=paths=import \
  --go_opt=module=github.com/FoggGhostt/distributed-load-testing-application \
  --go-grpc_out=gen \
  --go-grpc_opt=paths=import \
  --go-grpc_opt=module=github.com/FoggGhostt/distributed-load-testing-application \
  api/proto/shooting.proto

После выполнения команды будут сгенерированы файлы:

gen/shooting/v1/shooting.pb.go
gen/shooting/v1/shooting_grpc.pb.go

Они содержат:
Go-структуры для protobuf-сообщений

gRPC-интерфейсы сервера и клиента
Что в этих файлах нас ебать не должно, там все без нас работает