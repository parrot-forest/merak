%% Erlang / BEAM Parrot component (OTP 27) answering bin:merak.session.Notify#v1
-module(merak_session_comp).
-export([parrot_init/1, parrot_service/3]).

parrot_init(_Context) ->
    Tab = ets:new(merak_sessions, [set, private]),
    {ok, #{sessions => Tab}}.

parrot_service(<<"bin:merak.session.Notify#v1">>, Payload, State = #{sessions := Tab}) ->
    #{<<"orderId">> := OrderId, <<"state">> := OrderState} = json:decode(Payload),
    ets:insert(Tab, {OrderId, OrderState, erlang:system_time(millisecond)}),
    Reply = json:encode(#{<<"ok">> => true, <<"orderId">> => OrderId}),
    {reply, {<<"bin:merak.session.Notified#v1">>, iolist_to_binary(Reply)}, State}.
